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
            let d: f32 = c.iter().zip(vector).map(|(x, y)| (x - y) * (x - y)).sum();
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
    let hot_vectors: Vec<Vec<f32>> =
        hot_rows.iter().map(|row| data[*row].clone()).collect();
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
            (
                nlist as u32 + 1,
                plan.centroids[1].clone(),
                halves[1].clone(),
            ),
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
        let file_size =
            lakesoul_vector::rabitq::segment::write_segment(&istore, &filename, &data, 0)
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
                    let d: f32 =
                        v.iter().zip(query).map(|(x, y)| (x - y) * (x - y)).sum();
                    (d, row)
                })
                .collect();
            scored.sort_by(|a, b| a.0.total_cmp(&b.0));
            scored.iter().take(10).map(|(_, row)| *row).collect()
        };
        let a = baseline.search(query, params.clone()).unwrap();
        let b = split_index.search(query, params.clone()).unwrap();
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
    println!("baseline recall={baseline_recall:.4} split recall={split_recall:.4}");
    assert!(
        split_recall + 0.005 >= baseline_recall,
        "split must not regress recall: baseline {baseline_recall}, split {split_recall}"
    );
}

// ---------------------------------------------------------------------------
// Real SIFT data: build with the production k-means path, split its hottest
// cluster at the segment layer, and compare recall and in-memory latency.
// ---------------------------------------------------------------------------

fn load_sift(n: usize) -> Option<Vec<Vec<f32>>> {
    let path = std::env::var("SIFT_F32").unwrap_or_else(|_| "/tmp/sift-1m.f32".into());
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

fn latency_p50_p99<F: FnMut(&[f32])>(queries: &[Vec<f32>], mut search: F) -> (f64, f64) {
    let mut latencies = Vec::with_capacity(queries.len());
    for query in queries {
        let started = std::time::Instant::now();
        search(query);
        latencies.push(started.elapsed().as_secs_f64() * 1e6);
    }
    latencies.sort_by(|a, b| a.total_cmp(b));
    (
        latencies[latencies.len() / 2],
        latencies[(latencies.len() * 99 / 100).min(latencies.len() - 1)],
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires /tmp/sift-1m.f32; run explicitly with --ignored"]
async fn sift_split_cluster_recall_and_latency() {
    for &(n, nlist) in &[(100_000usize, 256usize), (1_000_000usize, 1024usize)] {
        let Some(data) = load_sift(n) else {
            eprintln!("SIFT dump missing; skipping n={n}");
            continue;
        };
        let batches: Vec<Vec<f32>> = data
            .chunks(65_536)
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
        let istore = IndexStore::new(Arc::clone(&store), format!("sift-split-{n}"));
        let (header, segments) = baseline.write_base_segments(&istore).await.unwrap();
        let index_bytes: u64 = segments.iter().map(|segment| segment.file_size).sum();

        // Hottest cluster from its segment data.
        let hot = segments
            .iter()
            .max_by_key(|segment| segment.num_vectors)
            .expect("segments");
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
        assert!(hot_rows.len() >= 4);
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
        let new_id = nlist as u32;
        let started = std::time::Instant::now();
        let new_segments = build_cluster_segments(
            &header,
            &[
                (new_id, plan.centroids[0].clone(), halves[0].clone()),
                (new_id + 1, plan.centroids[1].clone(), halves[1].clone()),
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
            let file_size = lakesoul_vector::rabitq::segment::write_segment(
                &istore, &filename, &data, 0,
            )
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
        assert_eq!(split_index.len(), n);

        let queries: Vec<Vec<f32>> = (0..20)
            .map(|i| data[(i * (n / 20)).min(n - 1)].clone())
            .collect();
        let params = SearchParams::new(10, 32);
        let mut baseline_recall = 0.0f64;
        let mut split_recall = 0.0f64;
        for query in &queries {
            let truth = exact_top_k(&data, query, 10);
            let a = baseline.search(query, params.clone()).unwrap();
            let b = split_index.search(query, params.clone()).unwrap();
            assert_eq!(a.len(), b.len());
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
        let (baseline_p50, baseline_p99) = latency_p50_p99(&queries, |query| {
            baseline.search(query, params.clone()).unwrap();
        });
        let (split_p50, split_p99) = latency_p50_p99(&queries, |query| {
            split_index.search(query, params.clone()).unwrap();
        });
        println!(
            "{{\"case\":\"sift_split_real\",\"n\":{n},\"nlist\":{nlist},\"hot_rows\":{},\"build_s\":{build_s:.3},\"split_s\":{split_s:.6},\"encode_s\":{encode_s:.6},\"index_bytes\":{index_bytes},\"split_bytes\":{split_bytes},\"split_bytes_vs_index\":{:.6},\"baseline_recall\":{baseline_recall:.4},\"split_recall\":{split_recall:.4},\"baseline_p50_us\":{baseline_p50:.1},\"baseline_p99_us\":{baseline_p99:.1},\"split_p50_us\":{split_p50:.1},\"split_p99_us\":{split_p99:.1}}}",
            hot_rows.len(),
            split_bytes as f64 / index_bytes as f64,
        );
        assert!(
            split_recall + 0.005 >= baseline_recall,
            "split regressed recall: baseline {baseline_recall}, split {split_recall}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_two_clusters_preserves_recall() {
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
    let istore = IndexStore::new(Arc::clone(&store), "merge-recall".into());
    let (header, segments) = baseline.write_base_segments(&istore).await.unwrap();

    // Two smallest clusters are merged into one new id; the merge target keeps
    // the larger cluster's centroid unchanged (LIRE).
    // LIRE merges the closest centroid pair, not the smallest clusters.
    let mut best = (f32::INFINITY, 0u32, 1u32);
    for a in 0..nlist {
        for b in a + 1..nlist {
            let d: f32 = centroids[a]
                .iter()
                .zip(&centroids[b])
                .map(|(x, y)| (x - y) * (x - y))
                .sum();
            if d < best.0 {
                best = (d, a as u32, b as u32);
            }
        }
    }
    let id_a = best.1;
    let id_b = best.2;
    let mut rows = Vec::new();
    for (row, cluster) in assignment.iter().enumerate() {
        if *cluster as u32 == id_a || *cluster as u32 == id_b {
            rows.push((IndexKey::new((row as u64).to_le_bytes()), data[row].clone()));
        }
    }
    let target = if assignment.iter().filter(|a| **a == id_a as usize).count()
        >= assignment.iter().filter(|a| **a == id_b as usize).count()
    {
        id_a
    } else {
        id_b
    };
    let merged_segments = build_cluster_segments(
        &header,
        &[(nlist as u32, centroids[target as usize].clone(), rows)],
    )
    .unwrap();
    let mut rebuilt: Vec<SegmentEntry> = segments
        .iter()
        .filter(|segment| segment.cluster_id != id_a && segment.cluster_id != id_b)
        .cloned()
        .collect();
    for data in merged_segments {
        let filename = segment_filename(data.cluster_id, 0);
        let file_size =
            lakesoul_vector::rabitq::segment::write_segment(&istore, &filename, &data, 0)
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
    let merged = IvfRabitqIndex::load_from_segments(&istore, &header, &rebuilt)
        .await
        .unwrap();
    assert_eq!(merged.len(), n);

    let queries: Vec<Vec<f32>> = (0..16).map(|q| vector(q * 37 + 5)).collect();
    let params = SearchParams::new(10, 8);
    let mut base_recall = 0.0;
    let mut merge_recall = 0.0;
    for query in &queries {
        let truth: Vec<usize> = {
            let mut scored: Vec<(f32, usize)> = data
                .iter()
                .enumerate()
                .map(|(row, v)| {
                    let d: f32 =
                        v.iter().zip(query).map(|(x, y)| (x - y) * (x - y)).sum();
                    (d, row)
                })
                .collect();
            scored.sort_by(|a, b| a.0.total_cmp(&b.0));
            scored.iter().take(10).map(|(_, row)| *row).collect()
        };
        let a = baseline.search(query, params.clone()).unwrap();
        let b = merged.search(query, params.clone()).unwrap();
        base_recall += recall(
            &a.iter().map(|h| h.id.clone()).collect::<Vec<_>>(),
            &truth,
            10,
        );
        merge_recall += recall(
            &b.iter().map(|h| h.id.clone()).collect::<Vec<_>>(),
            &truth,
            10,
        );
    }
    base_recall /= queries.len() as f64;
    merge_recall /= queries.len() as f64;
    println!("merge baseline recall={base_recall:.4} merge recall={merge_recall:.4}");
    assert!(
        base_recall - merge_recall <= 0.005,
        "merge regressed recall: baseline {base_recall}, merge {merge_recall}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires /tmp/sift-1m.f32; run explicitly with --ignored"]
async fn sift_merge_closest_pair_recall() {
    let n = 100_000usize;
    let nlist = 256usize;
    let Some(data) = load_sift(n) else { return };
    let batches: Vec<Vec<f32>> = data
        .chunks(65_536)
        .map(|c| c.iter().flatten().copied().collect())
        .collect();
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
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let istore = IndexStore::new(Arc::clone(&store), "sift-merge".into());
    let (header, segments) = baseline.write_base_segments(&istore).await.unwrap();
    let selector =
        lakesoul_vector::rabitq::segment::read_selector_for_header(&istore, &header)
            .await
            .unwrap()
            .unwrap();
    // Merge the closest centroid pair (LIRE trigger).
    let mut best = (f32::INFINITY, 0usize, 1usize);
    for a in 0..selector.len() {
        for b in a + 1..selector.len() {
            let d: f32 = selector[a]
                .1
                .iter()
                .zip(&selector[b].1)
                .map(|(x, y)| (x - y) * (x - y))
                .sum();
            if d < best.0 {
                best = (d, a, b);
            }
        }
    }
    let (_, ia, ib) = best;
    let (id_a, cent_a) = selector[ia].clone();
    let (id_b, _) = selector[ib].clone();
    let mut rows = Vec::new();
    for segment in segments
        .iter()
        .filter(|s| s.cluster_id == id_a || s.cluster_id == id_b)
    {
        let seg = lakesoul_vector::rabitq::segment::read_segment_full(
            &istore,
            &segment.segment_filename,
        )
        .await
        .unwrap();
        for key in &seg.ids {
            let row = u64::from_le_bytes(key.as_bytes().try_into().unwrap()) as usize;
            rows.push((key.clone(), data[row].clone()));
        }
    }
    // Selector centroids are stored rotated; build_cluster_segments expects a
    // raw-space centroid, so derive the merge target from the raw rows.
    let mut target = vec![0.0f64; DIM];
    for (_, row) in &rows {
        for (value, slot) in row.iter().zip(target.iter_mut()) {
            *slot += f64::from(*value);
        }
    }
    let inv = 1.0 / rows.len() as f64;
    let cent_a: Vec<f32> = target.iter().map(|value| (value * inv) as f32).collect();
    let merged =
        build_cluster_segments(&header, &[(nlist as u32, cent_a, rows)]).unwrap();
    let mut rebuilt: Vec<SegmentEntry> = segments
        .iter()
        .filter(|s| s.cluster_id != id_a && s.cluster_id != id_b)
        .cloned()
        .collect();
    for seg_data in merged {
        let filename = segment_filename(seg_data.cluster_id, 0);
        let file_size = lakesoul_vector::rabitq::segment::write_segment(
            &istore, &filename, &seg_data, 0,
        )
        .await
        .unwrap();
        rebuilt.push(SegmentEntry {
            cluster_id: seg_data.cluster_id,
            segment_version: 0,
            segment_filename: filename,
            num_vectors: seg_data.ids.len() as u32,
            file_size,
            data_files: Vec::new(),
            birth_version: 1,
        });
    }
    let merged_index = IvfRabitqIndex::load_from_segments(&istore, &header, &rebuilt)
        .await
        .unwrap();
    assert_eq!(merged_index.len(), n);
    let queries: Vec<Vec<f32>> = (0..20).map(|i| data[i * (n / 20)].clone()).collect();
    let params = SearchParams::new(10, 32);
    let (mut base_r, mut merge_r) = (0.0f64, 0.0f64);
    for q in &queries {
        let truth = exact_top_k(&data, q, 10);
        let a = baseline.search(q, params.clone()).unwrap();
        let b = merged_index.search(q, params.clone()).unwrap();
        base_r += recall(
            &a.iter().map(|h| h.id.clone()).collect::<Vec<_>>(),
            &truth,
            10,
        );
        merge_r += recall(
            &b.iter().map(|h| h.id.clone()).collect::<Vec<_>>(),
            &truth,
            10,
        );
    }
    base_r /= queries.len() as f64;
    merge_r /= queries.len() as f64;
    println!("sift merge baseline recall={base_r:.4} merge recall={merge_r:.4}");
    assert!(base_r - merge_r <= 0.005);
}
