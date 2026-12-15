// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Repack a shard into one pack object without retraining and verify the
//! loaded index answers the same as the original segment layout.

use std::sync::Arc;

use lakesoul_vector::compaction::repack_encoded_shard;
use lakesoul_vector::{
    IndexKey, IndexStore, IvfRabitqIndex, Metric, RotatorType, SearchParams,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;

const DIM: usize = 16;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repack_preserves_search_results_and_centroids() {
    let n = 1024usize;
    let nlist = 8usize;
    let data: Vec<Vec<f32>> = (0..n)
        .map(|row| {
            (0..DIM)
                .map(|d| ((row * 31 + d * 17) % 101) as f32 / 101.0 - 0.5)
                .collect()
        })
        .collect();
    let centroids: Vec<Vec<f32>> = (0..nlist)
        .map(|c| {
            (0..DIM)
                .map(|d| ((c * 37 + d * 13) % 89) as f32 / 89.0 - 0.5)
                .collect()
        })
        .collect();
    let assignment: Vec<usize> = data
        .iter()
        .map(|vector| {
            centroids
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    let d: f32 =
                        c.iter().zip(vector).map(|(x, y)| (x - y) * (x - y)).sum();
                    (i, d)
                })
                .min_by(|a, b| a.1.total_cmp(&b.1))
                .unwrap()
                .0
        })
        .collect();
    let index = IvfRabitqIndex::train_with_clusters(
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
    let source = IndexStore::new(Arc::clone(&store), "repack-source".into());
    let output = IndexStore::new(Arc::clone(&store), "repack-output".into());
    let (header, segments) = index.write_base_segments(&source).await.unwrap();
    let (repacked, bytes) = repack_encoded_shard(&source, &output, &header, &segments)
        .await
        .unwrap();
    assert!(bytes > 0);
    assert_eq!(repacked.len(), segments.len());
    assert!(
        repacked
            .iter()
            .all(|entry| entry.segment_filename.contains('#'))
    );
    // One pack object exists; catalog entries are ranges inside it.
    assert!(!repacked.is_empty());
    let loaded = IvfRabitqIndex::load_from_segments(&output, &header, &repacked)
        .await
        .unwrap();
    assert_eq!(loaded.len(), n);

    let params = SearchParams::new(10, 8);
    for query in data.iter().take(8) {
        let a = index.search(query, params.clone()).unwrap();
        let b = loaded.search(query, params.clone()).unwrap();
        assert_eq!(a.len(), b.len());
        for (x, y) in a.iter().zip(b.iter()) {
            assert_eq!(x.id, y.id);
            assert_eq!(x.score.to_bits(), y.score.to_bits());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repack_applies_mutation_and_drops_deleted_rows() {
    use lakesoul_vector::compaction::repack_compacted_shard;
    use lakesoul_vector::rabitq::mutation::MutationState;
    let n = 256usize;
    let nlist = 8usize;
    let data: Vec<Vec<f32>> = (0..n)
        .map(|row| {
            (0..DIM)
                .map(|d| ((row * 17 + d * 11) % 97) as f32 / 97.0 - 0.5)
                .collect()
        })
        .collect();
    let centroids: Vec<Vec<f32>> = (0..nlist)
        .map(|c| {
            (0..DIM)
                .map(|d| ((c * 23 + d * 7) % 89) as f32 / 89.0 - 0.5)
                .collect()
        })
        .collect();
    let assignment: Vec<usize> = data
        .iter()
        .map(|vector| {
            centroids
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    let d: f32 =
                        c.iter().zip(vector).map(|(x, y)| (x - y) * (x - y)).sum();
                    (i, d)
                })
                .min_by(|a, b| a.1.total_cmp(&b.1))
                .unwrap()
                .0
        })
        .collect();
    let index = IvfRabitqIndex::train_with_clusters(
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
    let source = IndexStore::new(Arc::clone(&store), "repack-mut-source".into());
    let output = IndexStore::new(Arc::clone(&store), "repack-mut-output".into());
    let (header, mut segments) = index.write_base_segments(&source).await.unwrap();
    for segment in &mut segments {
        segment.birth_version = 1;
    }
    let deleted = IndexKey::new(0u64.to_le_bytes());
    let mutation = MutationState::new(2, 1, vec![(deleted.clone(), 2)]);
    let (repacked, _bytes) =
        repack_compacted_shard(&source, &output, &header, &segments, &mutation, 2)
            .await
            .unwrap();
    let loaded = IvfRabitqIndex::load_from_segments(&output, &header, &repacked)
        .await
        .unwrap();
    assert_eq!(loaded.len(), n - 1);
    let params = SearchParams::new(20, 8);
    for query in data.iter().take(8) {
        let hits = loaded.search(query, params.clone()).unwrap();
        assert!(!hits.iter().any(|hit| hit.id == deleted));
    }
}
