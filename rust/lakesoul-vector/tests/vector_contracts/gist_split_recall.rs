// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! GIST-960 segment-level split prototype: build the production k-means index,
//! split its hottest cluster, reassemble, and compare recall and latency.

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

const DIM: usize = 960;
fn config() -> (usize, usize) {
    let n = std::env::var("GIST_N")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(100_000);
    let nlist = if n >= 1_000_000 { 1024 } else { 256 };
    (n, nlist)
}

fn load_gist(n: usize) -> Option<Vec<Vec<f32>>> {
    let path = std::env::var("GIST_F32").unwrap_or_else(|_| "/tmp/gist-100k.f32".into());
    let bytes = std::fs::read(path).ok()?;
    if bytes.len() < n * DIM * 4 {
        return None;
    }
    let mut data = Vec::with_capacity(n);
    for row in 0..n {
        let mut vector = Vec::with_capacity(DIM);
        for d in 0..DIM {
            let offset = (row * DIM + d) * 4;
            vector.push(f32::from_le_bytes(
                bytes[offset..offset + 4].try_into().ok()?,
            ));
        }
        data.push(vector);
    }
    Some(data)
}

fn exact_top_k(data: &[Vec<f32>], query: &[f32], k: usize) -> Vec<usize> {
    let mut scored: Vec<(f32, usize)> = data
        .iter()
        .enumerate()
        .map(|(row, vector)| {
            let distance: f32 = vector
                .iter()
                .zip(query)
                .map(|(a, b)| (a - b) * (a - b))
                .sum();
            (distance, row)
        })
        .collect();
    scored.sort_by(|a, b| a.0.total_cmp(&b.0));
    scored.iter().take(k).map(|(_, row)| *row).collect()
}

fn recall(found: &[IndexKey], truth: &[usize], k: usize) -> f64 {
    let rows: Vec<usize> = found
        .iter()
        .map(|key| u64::from_le_bytes(key.as_bytes().try_into().unwrap()) as usize)
        .collect();
    rows.iter()
        .take(k)
        .filter(|row| truth.contains(row))
        .count() as f64
        / k as f64
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires /tmp/gist-100k.f32; run explicitly with --ignored"]
async fn gist_split_cluster_recall_and_latency() {
    let (n, nlist) = config();
    let Some(data) = load_gist(n) else {
        eprintln!("GIST dump missing; skipping");
        return;
    };
    let batches: Vec<Vec<f32>> = data
        .chunks(32_768)
        .map(|chunk| chunk.iter().flatten().copied().collect())
        .collect();
    let started = std::time::Instant::now();
    let baseline = IvfRabitqIndex::train_from_batches(
        &batches,
        DIM,
        n,
        nlist,
        7,
        Metric::L2,
        RotatorType::FhtKacRotator,
        42,
        false,
    )
    .unwrap();
    let build_s = started.elapsed().as_secs_f64();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let istore = IndexStore::new(Arc::clone(&store), "gist-split".into());
    let (header, segments) = baseline.write_base_segments(&istore).await.unwrap();
    let index_bytes: u64 = segments.iter().map(|segment| segment.file_size).sum();
    let hot = segments
        .iter()
        .max_by_key(|segment| segment.num_vectors)
        .unwrap();
    let hot_data = lakesoul_vector::rabitq::segment::read_segment_full(
        &istore,
        &hot.segment_filename,
    )
    .await
    .unwrap();
    let hot_rows: Vec<usize> = hot_data
        .ids
        .iter()
        .map(|key| u64::from_le_bytes(key.as_bytes().try_into().unwrap()) as usize)
        .collect();
    let hot_vectors: Vec<Vec<f32>> =
        hot_rows.iter().map(|row| data[*row].clone()).collect();
    let started = std::time::Instant::now();
    let plan = split_cluster(&hot_vectors, 50).unwrap();
    let split_s = started.elapsed().as_secs_f64();
    let mut halves: Vec<Vec<(IndexKey, Vec<f32>)>> = vec![Vec::new(), Vec::new()];
    for (position, row) in hot_rows.iter().enumerate() {
        let half = plan.assignment[position] as usize;
        halves[half].push((
            IndexKey::new((*row as u64).to_le_bytes()),
            data[*row].clone(),
        ));
    }
    let started = std::time::Instant::now();
    let new_segments = build_cluster_segments(
        &header,
        &[
            (nlist as u32, plan.centroids[0].clone(), halves[0].clone()),
            (
                nlist as u32 + 1,
                plan.centroids[1].clone(),
                halves[1].clone(),
            ),
        ],
    )
    .unwrap();
    let mut rebuilt: Vec<SegmentEntry> = segments
        .iter()
        .filter(|segment| segment.cluster_id != hot.cluster_id)
        .cloned()
        .collect();
    let mut split_bytes = 0u64;
    for data in new_segments {
        let filename = segment_filename(data.cluster_id, 0);
        let file_size =
            lakesoul_vector::rabitq::segment::write_segment(&istore, &filename, &data, 0)
                .await
                .unwrap();
        split_bytes += file_size;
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
    let encode_s = started.elapsed().as_secs_f64();
    let split_index = IvfRabitqIndex::load_from_segments(&istore, &header, &rebuilt)
        .await
        .unwrap();

    let queries: Vec<Vec<f32>> = (0..20)
        .map(|i| data[(i * (n / 20)).min(n - 1)].clone())
        .collect();
    let params = SearchParams::new(10, 32);
    let mut baseline_recall = 0.0f64;
    let mut split_recall = 0.0f64;
    let mut baseline_p99 = 0f64;
    let mut split_p99 = 0f64;
    for query in &queries {
        let truth = exact_top_k(&data, query, 10);
        let started = std::time::Instant::now();
        let a = baseline.search(query, params.clone()).unwrap();
        let a_us = started.elapsed().as_secs_f64() * 1e6;
        let started = std::time::Instant::now();
        let b = split_index.search(query, params.clone()).unwrap();
        let b_us = started.elapsed().as_secs_f64() * 1e6;
        baseline_p99 = baseline_p99.max(a_us);
        split_p99 = split_p99.max(b_us);
        baseline_recall += recall(
            &a.iter().map(|hit| hit.id.clone()).collect::<Vec<_>>(),
            &truth,
            10,
        );
        split_recall += recall(
            &b.iter().map(|hit| hit.id.clone()).collect::<Vec<_>>(),
            &truth,
            10,
        );
    }
    baseline_recall /= queries.len() as f64;
    split_recall /= queries.len() as f64;
    println!(
        "{{\"case\":\"gist_split_real\",\"n\":{n},\"dim\":{DIM},\"nlist\":{nlist},\"hot_rows\":{},\"build_s\":{build_s:.3},\"split_s\":{split_s:.6},\"encode_s\":{encode_s:.6},\"index_bytes\":{index_bytes},\"split_bytes\":{split_bytes},\"split_bytes_vs_index\":{:.6},\"baseline_recall\":{baseline_recall:.4},\"split_recall\":{split_recall:.4},\"baseline_p99_us\":{baseline_p99:.1},\"split_p99_us\":{split_p99:.1}}}",
        hot_rows.len(),
        split_bytes as f64 / index_bytes as f64,
    );
    // The target allows at most a 0.5-point recall difference.
    assert!(
        baseline_recall - split_recall <= 0.005 + 1e-9,
        "split regressed recall: baseline {baseline_recall}, split {split_recall}"
    );
}
