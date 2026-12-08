use super::*;
use crate::LazyIvfIndex;
use crate::rabitq::ivf::{
    IdAndVecBatch, IvfRabitqIndex, Metric, RotatorType, SearchParams,
};
use crate::rabitq::key::IndexKey;
use crate::rabitq::segment::IndexStore;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use rand::Rng;
use rand::SeedableRng;
use std::sync::Arc;

fn unit_vector(rng: &mut StdRng, dim: usize) -> Vec<f32> {
    let mut v: Vec<f32> = (0..dim).map(|_| rng.gen_range(-1.0f32..1.0)).collect();
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    for x in &mut v {
        *x /= norm;
    }
    v
}

fn make_batch(ids: std::ops::Range<usize>, vectors: &[Vec<f32>]) -> IdAndVecBatch {
    IdAndVecBatch {
        ids: ids
            .map(|i| IndexKey::new((i as u64).to_le_bytes()))
            .collect(),
        vectors: vectors.iter().flat_map(|v| v.iter().copied()).collect(),
    }
}

/// Incremental writes (base segments + flushed deltas) must keep the same
/// index-only ranking quality as a fresh build for every supported metric.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_delta_preserves_metric_recall() {
    let dim = 64usize;
    let nlist = 16usize;
    let bits = 7usize;
    let mut rng = StdRng::seed_from_u64(11);
    let base: Vec<Vec<f32>> = (0..2000).map(|_| unit_vector(&mut rng, dim)).collect();
    // Four incremental commits, like a stream of upsert writes: each one is
    // loaded from the on-disk segments and flushes its own delta segments.
    let commits: Vec<Vec<Vec<f32>>> = (0..4)
        .map(|_| (0..500).map(|_| unit_vector(&mut rng, dim)).collect())
        .collect();
    for metric in [Metric::L2, Metric::InnerProduct] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!("incremental-metric-{metric:?}");
        let istore = IndexStore::new(Arc::clone(&store), prefix.clone());
        let mut builder = IvfRabitqBuilder::new(
            dim,
            nlist,
            bits,
            metric,
            RotatorType::FhtKacRotator,
            7,
            true,
            7,
        );
        let base_batch = make_batch(0..base.len(), &base);
        builder.insert_batch(base_batch.clone()).unwrap();
        let index = builder
            .build(|| futures::stream::iter(vec![base_batch.clone()]))
            .await
            .unwrap();
        let (mut header, mut segments) =
            index.write_base_segments(&istore).await.unwrap();

        let mut next_id = base.len();
        for commit in &commits {
            let mut incremental = IvfRabitqBuilder::load(&istore, &header, &segments)
                .await
                .unwrap();
            let batch = make_batch(next_id..next_id + commit.len(), commit);
            next_id += commit.len();
            incremental.insert_batch(batch).unwrap();
            let (new_header, delta_segments) = incremental.flush(&istore).await.unwrap();
            header = new_header;
            segments.extend(delta_segments);
        }

        let loaded = IvfRabitqIndex::load_from_segments(&istore, &header, &segments)
            .await
            .unwrap();
        let lazy = LazyIvfIndex::open(
            Arc::clone(&store),
            &prefix.clone(),
            1,
            &header,
            &segments,
            None,
        )
        .await
        .unwrap();

        // Random query recall against brute force: self-queries would hide a
        // score-sign/offset mismatch because the row's own dot product wins
        // even when the whole segment is scored on a different scale.
        let all_vectors: Vec<Vec<f32>> = base
            .iter()
            .chain(commits.iter().flat_map(|commit| commit.iter()))
            .cloned()
            .collect();
        let all_ids: Vec<IndexKey> = (0..all_vectors.len())
            .map(|i| IndexKey::new((i as u64).to_le_bytes()))
            .collect();
        let mut hits = 0usize;
        let mut total = 0usize;
        for _ in 0..50 {
            let query = unit_vector(&mut rng, dim);
            let mut exact: Vec<(usize, f32)> = all_vectors
                .iter()
                .enumerate()
                .map(|(i, vector)| {
                    let score = match metric {
                        Metric::L2 => vector
                            .iter()
                            .zip(&query)
                            .map(|(a, b)| (a - b) * (a - b))
                            .sum::<f32>(),
                        Metric::InnerProduct => {
                            -vector.iter().zip(&query).map(|(a, b)| a * b).sum::<f32>()
                        }
                    };
                    (i, score)
                })
                .collect();
            exact.sort_by(|a, b| a.1.total_cmp(&b.1));
            let truth: Vec<IndexKey> = exact
                .iter()
                .take(10)
                .map(|(i, _)| all_ids[*i].clone())
                .collect();
            let got: Vec<IndexKey> = loaded
                .search(&query, SearchParams::new(10, nlist))
                .unwrap()
                .into_iter()
                .map(|hit| hit.id)
                .collect();
            hits += got.iter().filter(|id| truth.contains(id)).count();
            total += 10;
        }
        let recall = hits as f64 / total as f64;
        eprintln!("{metric:?}: random-query recall@10 = {recall:.3}");
        assert!(
            recall >= 0.9,
            "{metric:?}: incremental index-only recall@10 {recall:.3}"
        );
    }
}

/// Single-cluster variant: every row is scanned, so a wrong delta score shows
/// up as wrong ordering without any cluster-selection effects.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_cluster_incremental_delta_keeps_score_conventions() {
    let dim = 64usize;
    let nlist = 1usize;
    let bits = 7usize;
    let mut rng = StdRng::seed_from_u64(31);
    let base: Vec<Vec<f32>> = (0..1000).map(|_| unit_vector(&mut rng, dim)).collect();
    let delta: Vec<Vec<f32>> = (0..1000).map(|_| unit_vector(&mut rng, dim)).collect();
    for metric in [Metric::L2, Metric::InnerProduct] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!("single-cluster-{metric:?}");
        let istore = IndexStore::new(Arc::clone(&store), prefix.clone());
        let mut builder = IvfRabitqBuilder::new(
            dim,
            nlist,
            bits,
            metric,
            RotatorType::FhtKacRotator,
            7,
            true,
            7,
        );
        let base_batch = make_batch(0..base.len(), &base);
        builder.insert_batch(base_batch.clone()).unwrap();
        let index = builder
            .build(|| futures::stream::iter(vec![base_batch.clone()]))
            .await
            .unwrap();
        let (header, base_segments) = index.write_base_segments(&istore).await.unwrap();

        let mut incremental = IvfRabitqBuilder::load(&istore, &header, &base_segments)
            .await
            .unwrap();
        incremental
            .insert_batch(make_batch(base.len()..base.len() + delta.len(), &delta))
            .unwrap();
        let (delta_header, delta_segments) = incremental.flush(&istore).await.unwrap();
        let mut all_segments = base_segments;
        all_segments.extend(delta_segments);
        let loaded =
            IvfRabitqIndex::load_from_segments(&istore, &delta_header, &all_segments)
                .await
                .unwrap();

        let all_vectors: Vec<Vec<f32>> = base.iter().chain(&delta).cloned().collect();
        let mut hits = 0usize;
        let mut total = 0usize;
        for _ in 0..50 {
            let query = unit_vector(&mut rng, dim);
            let mut exact: Vec<(usize, f32)> = all_vectors
                .iter()
                .enumerate()
                .map(|(i, vector)| {
                    let score = match metric {
                        Metric::L2 => vector
                            .iter()
                            .zip(&query)
                            .map(|(a, b)| (a - b) * (a - b))
                            .sum::<f32>(),
                        Metric::InnerProduct => {
                            -vector.iter().zip(&query).map(|(a, b)| a * b).sum::<f32>()
                        }
                    };
                    (i, score)
                })
                .collect();
            exact.sort_by(|a, b| a.1.total_cmp(&b.1));
            let truth: Vec<u64> = exact.iter().take(10).map(|(i, _)| *i as u64).collect();
            let got: Vec<u64> = loaded
                .search(&query, SearchParams::new(10, nlist))
                .unwrap()
                .into_iter()
                .map(|hit| u64::from_le_bytes(hit.id.as_bytes().try_into().unwrap()))
                .collect();
            hits += got.iter().filter(|id| truth.contains(id)).count();
            total += 10;
        }
        let recall = hits as f64 / total as f64;
        eprintln!("single-cluster {metric:?}: recall@10 = {recall:.3}");
        assert!(
            recall >= 0.9,
            "single-cluster {metric:?} incremental recall@10 {recall:.3}"
        );
    }
}

/// Base built with the bounded-output chunk flusher (several segment versions
/// per cluster) followed by one incremental delta, like the IO layer's
/// production build path.  Score conventions must survive the merge of several
/// chunk versions plus a delta run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chunk_flushed_base_plus_delta_keeps_score_conventions() {
    let dim = 64usize;
    let nlist = 1usize;
    let bits = 7usize;
    let mut rng = StdRng::seed_from_u64(41);
    let base: Vec<Vec<f32>> = (0..1000).map(|_| unit_vector(&mut rng, dim)).collect();
    let delta: Vec<Vec<f32>> = (0..1000).map(|_| unit_vector(&mut rng, dim)).collect();
    for metric in [Metric::L2, Metric::InnerProduct] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!("chunk-flush-{metric:?}");
        let istore = IndexStore::new(Arc::clone(&store), prefix.clone());
        let mut builder = IvfRabitqBuilder::new(
            dim,
            nlist,
            bits,
            metric,
            RotatorType::FhtKacRotator,
            7,
            true,
            7,
        );
        let mut batches = Vec::new();
        for start in (0..base.len()).step_by(100) {
            let end = (start + 100).min(base.len());
            let batch = make_batch(start..end, &base[start..end]);
            builder.insert_batch(batch.clone()).unwrap();
            batches.push(batch);
        }
        let batches_for_stream = batches.clone();
        let (index, base_segments) = builder
            .build_with_chunk_flush(
                || futures::stream::iter(batches_for_stream.clone()),
                IndexStore::new(Arc::clone(&store), prefix.clone()),
                1024,
            )
            .await
            .unwrap();
        eprintln!(
            "chunk-flush {metric:?}: base segments = {}",
            base_segments.len()
        );
        let base_header = index.index_header();

        let mut incremental =
            IvfRabitqBuilder::load(&istore, &base_header, &base_segments)
                .await
                .unwrap();
        incremental
            .insert_batch(make_batch(base.len()..base.len() + delta.len(), &delta))
            .unwrap();
        let (delta_header, delta_segments) = incremental.flush(&istore).await.unwrap();
        let mut all_segments = base_segments;
        all_segments.extend(delta_segments);
        let loaded =
            IvfRabitqIndex::load_from_segments(&istore, &delta_header, &all_segments)
                .await
                .unwrap();

        let all_vectors: Vec<Vec<f32>> = base.iter().chain(&delta).cloned().collect();
        let mut hits = 0usize;
        let mut total = 0usize;
        for _ in 0..50 {
            let query = unit_vector(&mut rng, dim);
            let mut exact: Vec<(usize, f32)> = all_vectors
                .iter()
                .enumerate()
                .map(|(i, vector)| {
                    let score = match metric {
                        Metric::L2 => vector
                            .iter()
                            .zip(&query)
                            .map(|(a, b)| (a - b) * (a - b))
                            .sum::<f32>(),
                        Metric::InnerProduct => {
                            -vector.iter().zip(&query).map(|(a, b)| a * b).sum::<f32>()
                        }
                    };
                    (i, score)
                })
                .collect();
            exact.sort_by(|a, b| a.1.total_cmp(&b.1));
            let truth: Vec<u64> = exact.iter().take(10).map(|(i, _)| *i as u64).collect();
            let got: Vec<u64> = loaded
                .search(&query, SearchParams::new(10, nlist))
                .unwrap()
                .into_iter()
                .map(|hit| u64::from_le_bytes(hit.id.as_bytes().try_into().unwrap()))
                .collect();
            hits += got.iter().filter(|id| truth.contains(id)).count();
            total += 10;
        }
        let recall = hits as f64 / total as f64;
        eprintln!("chunk-flush {metric:?}: recall@10 = {recall:.3}");
        assert!(
            recall >= 0.9,
            "chunk-flush {metric:?} incremental recall@10 {recall:.3}"
        );
    }
}

/// Reproduces the production per-shard shape: nlist=64 over ~100 base vectors,
/// then four successive 100-row delta commits.  Each cluster accumulates
/// segment versions 1..4, exercising the multi-version merge path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_delta_versions_keep_metric_recall() {
    let dim = 200usize;
    let nlist = 64usize;
    let mut rng = StdRng::seed_from_u64(91);
    let base: Vec<Vec<f32>> = (0..100).map(|_| unit_vector(&mut rng, dim)).collect();
    let deltas: Vec<Vec<Vec<f32>>> = (0..4)
        .map(|_| (0..100).map(|_| unit_vector(&mut rng, dim)).collect())
        .collect();
    for metric in [Metric::L2, Metric::InnerProduct] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!("multi-delta-{metric:?}");
        let istore = IndexStore::new(Arc::clone(&store), prefix.clone());
        let mut builder = IvfRabitqBuilder::new(
            dim,
            nlist,
            7,
            metric,
            RotatorType::FhtKacRotator,
            7,
            true,
            7,
        );
        let base_batch = make_batch(0..base.len(), &base);
        builder.insert_batch(base_batch.clone()).unwrap();
        let index = builder
            .build(|| futures::stream::iter(vec![base_batch.clone()]))
            .await
            .unwrap();
        let (header, base_segments) = index.write_base_segments(&istore).await.unwrap();
        let mut segments = base_segments;
        let mut header = header;
        let mut offset = base.len();
        for delta in &deltas {
            let mut incremental = IvfRabitqBuilder::load(&istore, &header, &segments)
                .await
                .unwrap();
            incremental
                .insert_batch(make_batch(offset..offset + delta.len(), delta))
                .unwrap();
            let (delta_header, delta_segments) =
                incremental.flush(&istore).await.unwrap();
            header = delta_header;
            segments.extend(delta_segments);
            offset += delta.len();
        }
        let loaded = IvfRabitqIndex::load_from_segments(&istore, &header, &segments)
            .await
            .unwrap();
        let mut all = base.clone();
        for delta in &deltas {
            all.extend(delta.clone());
        }
        let mut hits = 0usize;
        let mut total = 0usize;
        for _ in 0..50 {
            let query = unit_vector(&mut rng, dim);
            let mut exact: Vec<(usize, f32)> = all
                .iter()
                .enumerate()
                .map(|(i, vector)| {
                    let score: f32 = match metric {
                        Metric::L2 => vector
                            .iter()
                            .zip(&query)
                            .map(|(a, b)| (a - b) * (a - b))
                            .sum::<f32>(),
                        Metric::InnerProduct => {
                            -vector.iter().zip(&query).map(|(a, b)| a * b).sum::<f32>()
                        }
                    };
                    (i, score)
                })
                .collect();
            exact.sort_by(|a, b| a.1.total_cmp(&b.1));
            let truth: Vec<u64> = exact.iter().take(10).map(|(i, _)| *i as u64).collect();
            let got: Vec<u64> = loaded
                .search(&query, SearchParams::new(10, nlist))
                .unwrap()
                .into_iter()
                .map(|hit| u64::from_le_bytes(hit.id.as_bytes().try_into().unwrap()))
                .collect();
            hits += got.iter().filter(|id| truth.contains(id)).count();
            total += 10;
        }
        eprintln!(
            "multi-delta {metric:?}: recall@10 = {:.3} segments={}",
            hits as f64 / total as f64,
            segments.len()
        );
        assert!(
            hits as f64 / total as f64 >= 0.9,
            "multi-delta {metric:?} recall {:.3}",
            hits as f64 / total as f64
        );
    }
}

/// Production construction order: the base is written through the bounded
/// chunk flusher (as `build_fresh_streaming` does) and the deltas are appended
/// afterwards.  Mirrors a multi-commit import at the per-shard shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streaming_base_plus_deltas_keep_metric_recall() {
    let dim = 200usize;
    let nlist = 64usize;
    let mut rng = StdRng::seed_from_u64(93);
    let base: Vec<Vec<f32>> = (0..100).map(|_| unit_vector(&mut rng, dim)).collect();
    let deltas: Vec<Vec<Vec<f32>>> = (0..4)
        .map(|_| (0..100).map(|_| unit_vector(&mut rng, dim)).collect())
        .collect();
    for metric in [Metric::L2, Metric::InnerProduct] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!("streaming-base-{metric:?}");
        let istore = IndexStore::new(Arc::clone(&store), prefix.clone());
        let mut builder = IvfRabitqBuilder::new(
            dim,
            nlist,
            7,
            metric,
            RotatorType::FhtKacRotator,
            7,
            true,
            7,
        );
        let mut stream_batches = Vec::new();
        for start in (0..base.len()).step_by(32) {
            let end = (start + 32).min(base.len());
            let batch = make_batch(start..end, &base[start..end]);
            builder.insert_batch(batch.clone()).unwrap();
            stream_batches.push(batch);
        }
        let (index, mut segments) = builder
            .build_with_chunk_flush(
                || futures::stream::iter(stream_batches.clone()),
                IndexStore::new(Arc::clone(&store), prefix.clone()),
                1024,
            )
            .await
            .unwrap();
        let mut header = index.index_header();
        let mut offset = base.len();
        for delta in &deltas {
            let mut incremental = IvfRabitqBuilder::load(&istore, &header, &segments)
                .await
                .unwrap();
            incremental
                .insert_batch(make_batch(offset..offset + delta.len(), delta))
                .unwrap();
            let (delta_header, delta_segments) =
                incremental.flush(&istore).await.unwrap();
            header = delta_header;
            segments.extend(delta_segments);
            offset += delta.len();
        }
        let loaded = IvfRabitqIndex::load_from_segments(&istore, &header, &segments)
            .await
            .unwrap();
        let mut all = base.clone();
        for delta in &deltas {
            all.extend(delta.clone());
        }
        let mut hits = 0usize;
        let mut total = 0usize;
        for _ in 0..50 {
            let query = unit_vector(&mut rng, dim);
            let mut exact: Vec<(usize, f32)> = all
                .iter()
                .enumerate()
                .map(|(i, vector)| {
                    let score: f32 = match metric {
                        Metric::L2 => vector
                            .iter()
                            .zip(&query)
                            .map(|(a, b)| (a - b) * (a - b))
                            .sum::<f32>(),
                        Metric::InnerProduct => {
                            -vector.iter().zip(&query).map(|(a, b)| a * b).sum::<f32>()
                        }
                    };
                    (i, score)
                })
                .collect();
            exact.sort_by(|a, b| a.1.total_cmp(&b.1));
            let truth: Vec<u64> = exact.iter().take(10).map(|(i, _)| *i as u64).collect();
            let got: Vec<u64> = loaded
                .search(&query, SearchParams::new(10, nlist))
                .unwrap()
                .into_iter()
                .map(|hit| u64::from_le_bytes(hit.id.as_bytes().try_into().unwrap()))
                .collect();
            hits += got.iter().filter(|id| truth.contains(id)).count();
            total += 10;
        }
        eprintln!(
            "streaming-base {metric:?}: recall@10 = {:.3} segments={}",
            hits as f64 / total as f64,
            segments.len()
        );
    }
}
