// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Cost model for cluster-local split/merge versus a full shard build.
//!
//! This is a prototype benchmark: it builds a real IVF+RaBitQ index from
//! synthetic clustered data, then times `split_cluster`/`merge_clusters` on
//! the raw vectors of one cluster and estimates the bytes a local rewrite
//! would publish. It does not touch an object store or the catalog.
//!
//! Run with:
//! `cargo -q test --profile test-fast -p lakesoul-vector --test vector_contracts -- cluster_maintenance_cost:: --ignored --nocapture`

use std::sync::Arc;
use std::time::Instant;

use lakesoul_vector::rabitq::cluster_maintenance::{
    merge_clusters, plan_split_reassign, split_cluster,
};
use lakesoul_vector::{IndexStore, IvfRabitqIndex, Metric, RotatorType, SearchParams};
use object_store::memory::InMemory;

const DIM: usize = 128;
const BITS: usize = 7;

struct Synthetic {
    batches: Vec<Vec<f32>>,
    /// Raw vectors belonging to cluster 0 (rows are generated cluster-major).
    cluster0: Vec<Vec<f32>>,
    /// Raw vectors belonging to cluster 1.
    cluster1: Vec<Vec<f32>>,
}

fn deterministic_noise(row: usize, d: usize) -> f32 {
    // Cheap deterministic pseudo-noise in [-0.05, 0.05]; no RNG dependency.
    let mixed = (row as u64)
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .wrapping_add((d as u64).wrapping_mul(0xbf58_476d_1ce4_e5b9));
    (((mixed >> 40) & 0xffff) as f32 / 65535.0 - 0.5) * 0.1
}

fn centroid(cluster: usize) -> Vec<f32> {
    (0..DIM)
        .map(|d| ((cluster * 37 + d * 11) % 97) as f32 / 97.0 - 0.5)
        .collect()
}

fn build_synthetic(n: usize, nlist: usize) -> Synthetic {
    let centroids: Vec<Vec<f32>> = (0..nlist).map(centroid).collect();
    let mut batches = Vec::new();
    let mut cluster0 = Vec::new();
    let mut cluster1 = Vec::new();
    let mut batch = Vec::with_capacity(65_536 * DIM);
    for row in 0..n {
        let cluster = row % nlist;
        let c = &centroids[cluster];
        for d in 0..DIM {
            batch.push(c[d] + deterministic_noise(row, d));
        }
        if cluster == 0 {
            let mut vector = Vec::with_capacity(DIM);
            for d in 0..DIM {
                vector.push(c[d] + deterministic_noise(row, d));
            }
            cluster0.push(vector);
        } else if cluster == 1 {
            let mut vector = Vec::with_capacity(DIM);
            for d in 0..DIM {
                vector.push(c[d] + deterministic_noise(row, d));
            }
            cluster1.push(vector);
        }
        if batch.len() == 65_536 * DIM {
            batches.push(std::mem::take(&mut batch));
            batch = Vec::with_capacity(65_536 * DIM);
        }
    }
    if !batch.is_empty() {
        batches.push(batch);
    }
    Synthetic {
        batches,
        cluster0,
        cluster1,
    }
}

fn report_json(value: serde_json::Value) {
    println!(
        "{}",
        serde_json::to_string(&value).expect("serialize report")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "prototype cost model; run explicitly with --ignored"]
async fn cluster_split_merge_cost_vs_full_build() {
    for &(n, nlist) in &[(100_000usize, 256usize), (1_000_000usize, 1024usize)] {
        let synthetic = build_synthetic(n, nlist);
        let cluster_rows = synthetic.cluster0.len();
        assert!(cluster_rows > 2, "cluster must be splittable");

        // Full shard build, measured the same way the production builder is used.
        let started = Instant::now();
        let index = IvfRabitqIndex::train_from_batches(
            &synthetic.batches,
            DIM,
            n,
            nlist,
            BITS,
            Metric::L2,
            RotatorType::FhtKacRotator,
            42,
            false,
        )
        .expect("train index");
        let build_s = started.elapsed().as_secs_f64();

        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let istore = IndexStore::new(store, format!("cost-{n}"));
        let started = Instant::now();
        let (_header, segments) = index
            .write_base_segments(&istore)
            .await
            .expect("write base segments");
        let serialize_s = started.elapsed().as_secs_f64();
        let index_bytes: u64 = segments.iter().map(|segment| segment.file_size).sum();
        let bytes_per_row = index_bytes as f64 / n as f64;

        // Local split of one cluster's raw vectors (the operations a cluster
        // maintenance job would run after reading those rows via the locator).
        let started = Instant::now();
        let split = split_cluster(&synthetic.cluster0, 50).expect("split cluster");
        let split_s = started.elapsed().as_secs_f64();
        let split_bytes = bytes_per_row * cluster_rows as f64 * 1.02;

        // Boundary reassignment plan for the split: old posting plus one
        // neighbouring posting.
        let mean = |rows: &[Vec<f32>]| -> Vec<f32> {
            let mut sum = vec![0.0f64; DIM];
            for row in rows {
                for (acc, value) in sum.iter_mut().zip(row.iter()) {
                    *acc += f64::from(*value);
                }
            }
            let inv = 1.0 / rows.len() as f64;
            sum.iter().map(|value| (value * inv) as f32).collect()
        };
        let old_centroid = mean(&synthetic.cluster0);
        let neighbor_centroid = mean(&synthetic.cluster1);
        let started = Instant::now();
        let reassign = plan_split_reassign(
            0,
            &synthetic.cluster0,
            &old_centroid,
            &split.centroids,
            &[(1, synthetic.cluster1.clone(), neighbor_centroid)],
        )
        .expect("reassign plan");
        let reassign_s = started.elapsed().as_secs_f64();
        let reassign_bytes = bytes_per_row * reassign.moves.len() as f64 * 1.02;

        let mut merged = synthetic.cluster0.clone();
        merged.extend(synthetic.cluster1.iter().cloned());
        let started = Instant::now();
        let merge =
            merge_clusters(&synthetic.cluster0, &synthetic.cluster1).expect("merge");
        let merge_s = started.elapsed().as_secs_f64();
        let merge_rows = synthetic.cluster0.len() + synthetic.cluster1.len();
        let merge_bytes = bytes_per_row * merge_rows as f64 * 1.02;

        report_json(serde_json::json!({
            "n": n,
            "dim": DIM,
            "nlist": nlist,
            "full_build_s": build_s,
            "serialize_s": serialize_s,
            "index_bytes": index_bytes,
            "cluster_rows": cluster_rows,
            "split_s": split_s,
            "split_balance": split.balance,
            "split_iterations": split.iterations,
            "split_output_bytes_est": split_bytes,
            "split_bytes_vs_full": split_bytes / index_bytes as f64,
            "split_time_vs_full": split_s / build_s,
            "merge_s": merge_s,
            "merge_balance": merge.balance,
            "merge_rows": merge_rows,
            "merge_output_bytes_est": merge_bytes,
            "merge_time_vs_full": merge_s / build_s,
            "reassign_s": reassign_s,
            "reassign_moves": reassign.moves.len(),
            "reassign_old_candidates": reassign.old_candidates,
            "reassign_neighbor_candidates": reassign.neighbor_candidates,
            "reassign_bytes_est": reassign_bytes,
            "reassign_time_vs_full": reassign_s / build_s,
        }));
    }
}

// ---------------------------------------------------------------------------
// Split-layout prototype: build a baseline index whose hot cluster is
// oversized, split it with the prototype planner, rebuild the *same data* with
// the refined layout, and compare in-memory query p50/p99. The split CPU cost
// itself is reported separately by the main cost test; this measures the
// layout benefit a future catalog publication would expose.
// ---------------------------------------------------------------------------

fn skewed_data(n: usize, nlist: usize) -> (Vec<Vec<f32>>, Vec<Vec<f32>>, Vec<usize>) {
    let centroids: Vec<Vec<f32>> = (0..nlist).map(centroid).collect();
    let mut data = Vec::with_capacity(n);
    let mut assignment = Vec::with_capacity(n);
    // 40% of rows land in cluster 0, the rest spread over the other clusters.
    let hot = n * 2 / 5;
    for row in 0..n {
        let cluster = if row < hot {
            0
        } else {
            1 + ((row - hot) % (nlist - 1))
        };
        let c = &centroids[cluster];
        let mut v = Vec::with_capacity(DIM);
        for d in 0..DIM {
            v.push(c[d] + deterministic_noise(row, d));
        }
        data.push(v);
        assignment.push(cluster);
    }
    (data, centroids, assignment)
}

fn p50_p99(index: &IvfRabitqIndex, queries: &[Vec<f32>], nprobe: usize) -> (f64, f64) {
    let mut latencies = Vec::with_capacity(queries.len());
    for query in queries {
        let started = Instant::now();
        index
            .search(query, SearchParams::new(10, nprobe))
            .expect("search");
        latencies.push(started.elapsed().as_secs_f64() * 1e6);
    }
    latencies.sort_by(|a, b| a.total_cmp(b));
    let p50 = latencies[latencies.len() / 2];
    let p99 = latencies[(latencies.len() * 99 / 100).min(latencies.len() - 1)];
    (p50, p99)
}

#[test]
#[ignore = "prototype layout simulation; run explicitly with --ignored"]
fn split_layout_improves_hot_cluster_p99() {
    for &(n, nlist) in &[(100_000usize, 256usize), (1_000_000usize, 1024usize)] {
        let (data, centroids, assignment) = skewed_data(n, nlist);

        // Baseline layout: the hot cluster keeps all 40% of the rows.
        let started = Instant::now();
        let baseline = IvfRabitqIndex::train_with_clusters(
            &data,
            &centroids,
            &assignment,
            BITS,
            Metric::L2,
            RotatorType::FhtKacRotator,
            42,
            false,
        )
        .expect("baseline index");
        let baseline_build_s = started.elapsed().as_secs_f64();

        let mut queries: Vec<Vec<f32>> = (0..200)
            .map(|q| {
                let c = &centroids[q % nlist];
                (0..DIM)
                    .map(|d| c[d] + deterministic_noise(1_000_000 + q, d))
                    .collect()
            })
            .collect();
        // Half the queries target the hot region.
        for q in queries.iter_mut().take(100) {
            for (d, value) in q.iter_mut().enumerate() {
                *value = centroids[0][d] + deterministic_noise(2_000_000 + d, d);
            }
        }
        let (baseline_p50, baseline_p99) = p50_p99(&baseline, &queries, 32);

        // Split the hot cluster with the prototype planner.
        let hot_rows = data[..n * 2 / 5].to_vec();
        let started = Instant::now();
        let split = split_cluster(&hot_rows, 50).expect("split hot cluster");
        let split_s = started.elapsed().as_secs_f64();

        // Refined layout: replace centroid 0 by the two split centroids.
        let mut refined_centroids =
            vec![split.centroids[0].clone(), split.centroids[1].clone()];
        refined_centroids.extend(centroids[1..].iter().cloned());
        let refined_assignment: Vec<usize> = data
            .iter()
            .map(|vector| {
                refined_centroids
                    .iter()
                    .enumerate()
                    .min_by(|(_, a), (_, b)| {
                        let da: f32 =
                            a.iter().zip(vector).map(|(x, y)| (x - y) * (x - y)).sum();
                        let db: f32 =
                            b.iter().zip(vector).map(|(x, y)| (x - y) * (x - y)).sum();
                        da.total_cmp(&db)
                    })
                    .expect("non-empty centroids")
                    .0
            })
            .collect();
        let started = Instant::now();
        let refined = IvfRabitqIndex::train_with_clusters(
            &data,
            &refined_centroids,
            &refined_assignment,
            BITS,
            Metric::L2,
            RotatorType::FhtKacRotator,
            42,
            false,
        )
        .expect("refined index");
        let refined_build_s = started.elapsed().as_secs_f64();
        let (refined_p50, refined_p99) = p50_p99(&refined, &queries, 32);

        report_json(serde_json::json!({
            "case": "split_layout_p99",
            "n": n,
            "nlist": nlist,
            "hot_rows": hot_rows.len(),
            "baseline_build_s": baseline_build_s,
            "refined_build_s": refined_build_s,
            "split_plan_s": split_s,
            "baseline_p50_us": baseline_p50,
            "baseline_p99_us": baseline_p99,
            "refined_p50_us": refined_p50,
            "refined_p99_us": refined_p99,
            "p99_improvement": (baseline_p99 - refined_p99) / baseline_p99,
        }));
    }
}

// ---------------------------------------------------------------------------
// Real SIFT vectors: the same split/merge/reassign cost, measured on the
// benchmark dataset (SIFT-128 f32 dump). Skipped when the dump is absent.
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires /tmp/sift-1m.f32; run explicitly with --ignored"]
async fn sift_dataset_split_merge_cost() {
    for &(n, nlist) in &[(100_000usize, 256usize), (1_000_000usize, 1024usize)] {
        let Some(data) = load_sift(n) else {
            eprintln!("SIFT dump missing or short; skipping n={n}");
            continue;
        };
        // The full index build is the rebuild baseline measured on real data.
        let batches: Vec<Vec<f32>> = data
            .chunks(65_536)
            .map(|chunk| chunk.iter().flatten().copied().collect())
            .collect();
        let started = Instant::now();
        let index = IvfRabitqIndex::train_from_batches(
            &batches,
            DIM,
            n,
            nlist,
            BITS,
            Metric::L2,
            RotatorType::FhtKacRotator,
            42,
            false,
        )
        .expect("train SIFT index");
        let build_s = started.elapsed().as_secs_f64();
        // Actual full-index serialized bytes (real write amplification basis).
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let istore = IndexStore::new(Arc::clone(&store), format!("sift-{n}"));
        let (header, segments) = index
            .write_base_segments(&istore)
            .await
            .expect("write SIFT base");
        let index_bytes: u64 = segments.iter().map(|segment| segment.file_size).sum();

        let cluster_rows = (n / nlist).max(2);
        let hot: Vec<Vec<f32>> = data[..cluster_rows].to_vec();
        let neighbor: Vec<Vec<f32>> = data[cluster_rows..2 * cluster_rows].to_vec();
        let mean = |rows: &[Vec<f32>]| -> Vec<f32> {
            let mut sum = vec![0.0f64; DIM];
            for row in rows {
                for (acc, value) in sum.iter_mut().zip(row.iter()) {
                    *acc += f64::from(*value);
                }
            }
            let inv = 1.0 / rows.len() as f64;
            sum.iter().map(|value| (value * inv) as f32).collect()
        };
        let started = Instant::now();
        let split = split_cluster(&hot, 50).expect("split SIFT cluster");
        let split_s = started.elapsed().as_secs_f64();
        let old_centroid = mean(&hot);
        let neighbor_centroid = mean(&neighbor);
        let started = Instant::now();
        let reassign = plan_split_reassign(
            0,
            &hot,
            &old_centroid,
            &split.centroids,
            &[(1, neighbor.clone(), neighbor_centroid)],
        )
        .expect("reassign SIFT cluster");
        let reassign_s = started.elapsed().as_secs_f64();
        let started = Instant::now();
        let merge = merge_clusters(&hot, &neighbor).expect("merge SIFT cluster");
        let merge_s = started.elapsed().as_secs_f64();

        // Re-encode the split rows with the two new centroids and serialize
        // them: this is the actual split output size, not a per-row estimate.
        let split_assignment: Vec<usize> = hot
            .iter()
            .map(|vector| {
                let d0: f32 = split.centroids[0]
                    .iter()
                    .zip(vector)
                    .map(|(x, y)| (x - y) * (x - y))
                    .sum();
                let d1: f32 = split.centroids[1]
                    .iter()
                    .zip(vector)
                    .map(|(x, y)| (x - y) * (x - y))
                    .sum();
                usize::from(d1 < d0)
            })
            .collect();
        let started = Instant::now();
        let split_index = IvfRabitqIndex::train_with_clusters(
            &hot,
            &split.centroids,
            &split_assignment,
            BITS,
            Metric::L2,
            RotatorType::FhtKacRotator,
            42,
            false,
        )
        .expect("split-only index");
        let split_build_s = started.elapsed().as_secs_f64();
        let split_store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let split_istore =
            IndexStore::new(Arc::clone(&split_store), format!("split-{n}"));
        let (_split_header, split_segments) = split_index
            .write_base_segments(&split_istore)
            .await
            .expect("write split segments");
        let split_bytes: u64 =
            split_segments.iter().map(|segment| segment.file_size).sum();

        report_json(serde_json::json!({
            "case": "sift_split_merge",
            "n": n,
            "nlist": nlist,
            "build_s": build_s,
            "cluster_rows": cluster_rows,
            "split_s": split_s,
            "split_balance": split.balance,
            "reassign_s": reassign_s,
            "reassign_moves": reassign.moves.len(),
            "merge_s": merge_s,
            "merge_balance": merge.balance,
            "split_time_vs_build": split_s / build_s,
            "reassign_time_vs_build": reassign_s / build_s,
            "index_bytes": index_bytes,
            "split_build_s": split_build_s,
            "split_bytes": split_bytes,
            "split_bytes_vs_index": split_bytes as f64 / index_bytes as f64,
        }));
    }
}
