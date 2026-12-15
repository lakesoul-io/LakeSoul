// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Versioned selector artifacts: content-addressed paths carried in the index
//! header, with the fixed legacy path as a fallback.

use std::sync::Arc;

use lakesoul_vector::rabitq::segment::{
    IndexHeader, read_selector_for_header, write_selector, write_selector_versioned,
};
use lakesoul_vector::{IndexStore, Metric, RotatorType};
use object_store::memory::InMemory;

fn header(selector_path: Option<String>) -> IndexHeader {
    IndexHeader {
        dim: 8,
        padded_dim: 8,
        metric: Metric::L2,
        rotator_type: RotatorType::FhtKacRotator,
        rotator_data: vec![0; 4],
        ex_bits: 6,
        total_bits: 7,
        key_kind: 1,
        selector_path,
    }
}

#[tokio::test]
async fn versioned_selector_is_content_addressed_and_header_readable() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let istore = IndexStore::new(store, "shard".into());
    let entries = vec![(0u32, vec![0.0f32; 8]), (1, vec![1.0f32; 8])];
    let path = write_selector_versioned(&istore, &entries, 8)
        .await
        .unwrap();
    assert!(path.starts_with("_selectors/"), "{path}");
    assert!(path.ends_with(".bin"), "{path}");
    // Same centroids produce the same content-addressed object.
    let again = write_selector_versioned(&istore, &entries, 8)
        .await
        .unwrap();
    assert_eq!(path, again);

    let read = read_selector_for_header(&istore, &header(Some(path.clone())))
        .await
        .unwrap()
        .expect("selector");
    assert_eq!(read, entries);

    // Different centroids produce a different path.
    let other = vec![(0u32, vec![2.0f32; 8])];
    let other_path = write_selector_versioned(&istore, &other, 8).await.unwrap();
    assert_ne!(path, other_path);
}

#[tokio::test]
async fn legacy_header_falls_back_to_fixed_selector_path() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let istore = IndexStore::new(store, "legacy".into());
    let entries = vec![(0u32, vec![0.5f32; 8])];
    write_selector(&istore, &entries, 8).await.unwrap();
    let read = read_selector_for_header(&istore, &header(None))
        .await
        .unwrap()
        .expect("legacy selector");
    assert_eq!(read, entries);
}

#[test]
fn header_roundtrip_preserves_selector_path() {
    let header = header(Some("_selectors/abc.bin".into()));
    let bytes = header.serialize();
    let parsed = IndexHeader::deserialize(&bytes).unwrap();
    assert_eq!(parsed, header);
    assert_eq!(parsed.selector_path.as_deref(), Some("_selectors/abc.bin"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn versioned_and_legacy_selector_return_identical_results() {
    use lakesoul_vector::{IdAndVecBatch, IvfRabitqIndex, LazyIvfIndex};
    const DIM: usize = 16;
    let data: Vec<Vec<f32>> = (0..1024)
        .map(|row| {
            (0..DIM)
                .map(|d| ((row * 31 + d * 17) % 101) as f32 / 101.0 - 0.5)
                .collect()
        })
        .collect();
    let centroids: Vec<Vec<f32>> = (0..8)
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
                .map(|(i, centroid)| {
                    let d: f32 = centroid
                        .iter()
                        .zip(vector)
                        .map(|(x, y)| (x - y) * (x - y))
                        .sum();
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
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let istore = IndexStore::new(store.clone(), "parity".into());
    let (header, segments) = index.write_base_segments(&istore).await.unwrap();
    // Legacy fixed-path selector was written by write_base_segments.
    let versioned_path = index.write_selector_versioned(&istore).await.unwrap();
    let mut versioned_header = header.clone();
    versioned_header.selector_path = Some(versioned_path);

    let queries: Vec<Vec<f32>> = data.iter().take(8).cloned().collect();
    let legacy = LazyIvfIndex::open(store.clone(), "parity", 1, &header, &segments, None)
        .await
        .unwrap();
    let versioned =
        LazyIvfIndex::open(store, "parity", 1, &versioned_header, &segments, None)
            .await
            .unwrap();
    for query in &queries {
        let a = legacy.search(query, 10, 8, 1).unwrap();
        let b = versioned.search(query, 10, 8, 1).unwrap();
        assert_eq!(a.len(), b.len());
        for (x, y) in a.iter().zip(b.iter()) {
            assert_eq!(x.id, y.id, "selector versioning changed search results");
            assert_eq!(x.score.to_bits(), y.score.to_bits());
        }
    }
}
