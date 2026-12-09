// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Prototype split publication at the segment layer: split one cluster with
//! `split_cluster`, re-encode its rows into two new cluster segments with
//! `build_cluster_segments`, assemble the shard from the untouched segments plus
//! the split output, and compare ANN recall against the unsplit index and exact
//! brute force.

use std::sync::Arc;

use lakesoul_vector::rabitq::cluster_maintenance::{
    build_cluster_segments, split_cluster,
};
use lakesoul_vector::rabitq::segment::segment_filename;
use lakesoul_vector::{
    IndexKey, IndexStore, IvfRabitqIndex, Metric, RotatorType, SearchParams, SegmentEntry,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;

const DIM: usize = 16;

fn vector(row: usize) -> Vec<f32> {
    (0..DIM)
        .map(|d| ((row * 29 + d * 13) % 101) as f32 / 101.0 - 0.5)
        .collect()
}

fn nearest(vector: &[f32], centroids: &[Vec<f32>]) -> usize {
    centroids
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let d: f32 = c
                .iter()
                .zip(vector)
                .map(|(x, y)| (x - y) * (x - y))
                .sum();
            (i, d)
        })
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .unwrap()
        .0
}

fn recall(found: &[IndexKey], truth: &[usize], k: usize) -> f64 {
    let found_rows: Vec<usize> = found
        .iter()
        .map(|key| u64::from_le_bytes(key.as_bytes().try_into().unwrap()) as usize)
        .collect();
    let overlap = found_rows
        .iter()
        .take(k)
        .filter(|row| truth.contains(row))
        .count();
    overlap as f64 / k as f64
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_cluster_segments_preserve_or_improve_recall() {
    let n = 2048usize;
    let nlist = 8usize;
    let data: Vec<Vec<f32>> = (0..n).map(vector).collect();
    let centroids: Vec<Vec<f32>> = (0..nlist)
        .map(|c| {
            (0..DIM)
                .map(|d| ((c * 41 + d * 19) % 97) as f32 / 97.0 - 0.5)
                .collect()
        })
        .collect();
    let assignment: Vec<usize> = data.iter().map(|v| nearest(v, &centroids)).collect();
    let baseline = IvfRabitqIndex::train_with_clusters(
        &data,
        &centroids,
        &assignment,
        7,
        Metric::L2,
        RotatorType::FhtKacRotator,
        42,
        false,
    )
    .unwrap();

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let istore = IndexStore::new(Arc::clone(&store), "split-recall".into());
    let (header, segments) = baseline.write_base_segments(&istore).await.unwrap();

    // Split cluster 0's rows (keys are the row index encoded by the builder).
    let hot_rows: Vec<usize> = (0..n).filter(|row| assignment[*row] == 0).collect();
    let hot_vectors: Vec<Vec<f32>> = hot_rows.iter().map(|row| data[*row].clone()).collect();
    assert!(hot_vectors.len() >= 2);
    let plan = split_cluster(&hot_vectors, 50).unwrap();
    let mut halves: Vec<Vec<(IndexKey, Vec<f32>)>> = vec![Vec::new(), Vec::new()];
    for (position, row) in hot_rows.iter().enumerate() {
        let half = plan.assignment[position] as usize;
        halves[half].push((
            IndexKey::new((*row as u64).to_le_bytes()),
            data[*row].clone(),
        ));
    }
    let new_segments = build_cluster_segments(
        &header,
        &[
            (nlist as u32, plan.centroids[0].clone(), halves[0].clone()),
            (nlist as u32 + 1, plan.centroids[1].clone(), halves[1].clone()),
        ],
    )
    .unwrap();
    assert_eq!(new_segments.len(), 2);

    let mut rebuilt: Vec<SegmentEntry> = segments
        .iter()
        .filter(|segment| segment.cluster_id != 0)
        .cloned()
        .collect();
    for data in new_segments {
        let filename = segment_filename(data.cluster_id, 0);
        let file_size = lakesoul_vector::rabitq::segment::write_segment(
            &istore, &filename, &data, 0,
        )
        .await
        .unwrap();
        rebuilt.push(SegmentEntry {
            cluster_id: data.cluster_id,
            segment_version: 0,
            segment_filename: filename,
            num_vectors: data.ids.len() as u32,
            file_size,
            data_files: Vec::new(),
            birth_version: 1,
        });
    }
    let split_index = IvfRabitqIndex::load_from_segments(&istore, &header, &rebuilt)
        .await
        .unwrap();
    assert_eq!(split_index.len(), n);

    let queries: Vec<Vec<f32>> = (0..16).map(|q| vector(q * 37 + 3)).collect();
    let params = SearchParams::new(10, 8);
    let mut baseline_recall = 0.0;
    let mut split_recall = 0.0;
    for query in &queries {
        let truth: Vec<usize> = {
            let mut scored: Vec<(f32, usize)> = data
                .iter()
                .enumerate()
                .map(|(row, v)| {
                    let d: f32 = v
                        .iter()
                        .zip(query)
                        .map(|(x, y)| (x - y) * (x - y))
                        .sum();
                    (d, row)
                })
                .collect();
            scored.sort_by(|a, b| a.0.total_cmp(&b.0));
            scored.iter().take(10).map(|(_, row)| *row).collect()
        };
        let a = baseline.search(query, params.clone()).unwrap();
        let b = split_index.search(query, params.clone()).unwrap();
        baseline_recall += recall(&a.iter().map(|hit| hit.id.clone()).collect::<Vec<_>>(), &truth, 10);
        split_recall += recall(&b.iter().map(|hit| hit.id.clone()).collect::<Vec<_>>(), &truth, 10);
    }
    baseline_recall /= queries.len() as f64;
    split_recall /= queries.len() as f64;
    println!("baseline recall={baseline_recall:.4} split recall={split_recall:.4}");
    assert!(
        split_recall + 0.005 >= baseline_recall,
        "split must not regress recall: baseline {baseline_recall}, split {split_recall}"
    );
}
