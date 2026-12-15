// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Pre-fix regression for streaming fresh builds with empty clusters.
//!
//! A degenerate input (identical vectors, `nlist` clusters) makes K-Means
//! assign every row to cluster 0 and leave clusters 1..`nlist` empty. The
//! chunk-flushed fresh path must still materialise one version-0 centroid
//! anchor per cluster, exactly like the non-streaming fresh path
//! (`IvfRabitqIndex::write_base_segments` writes every cluster, including
//! empty ones). Without those anchors the published segment list has a
//! non-contiguous cluster-id set, which later eager loads silently compact and
//! shift.
//!
//! Expected pre-fix: the anchor assertion below fails because the chunk flush
//! skips empty clusters (`flush_cluster` early-returns for a clean cluster).
//! Expected post-fix: one v0 anchor per cluster, including centroid-only
//! anchors with `num_vectors == 0`.

use std::collections::BTreeSet;
use std::sync::Arc;

use lakesoul_vector::rabitq::segment::read_segment_centroid;
use lakesoul_vector::{
    IdAndVecBatch, IndexKey, IndexStore, IvfRabitqBuilder, IvfRabitqIndex, Metric,
    RotatorType, SegmentEntry, compact_encoded_snapshot,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;

const DIM: usize = 16;
const NLIST: usize = 4;
const VECTORS: usize = 8;

fn key(value: u64) -> IndexKey {
    IndexKey::new(value.to_le_bytes())
}

#[tokio::test]
async fn streaming_fresh_degenerate_input_needs_every_cluster_v0_anchor() {
    // Identical vectors keep every trained centroid identical, so every input
    // row is assigned to cluster 0 and clusters 1..=NLIST-1 stay empty.
    let identical = vec![1.5f32; DIM];
    let mut ids = Vec::with_capacity(VECTORS);
    let mut vectors = Vec::with_capacity(VECTORS * DIM);
    for index in 0..VECTORS {
        ids.push(key(index as u64));
        vectors.extend_from_slice(&identical);
    }
    let batch = IdAndVecBatch {
        ids: ids.clone(),
        vectors,
    };

    let mut builder = IvfRabitqBuilder::new(
        DIM,
        NLIST,
        7,
        Metric::L2,
        RotatorType::FhtKacRotator,
        42,
        false,
        1,
    );
    builder
        .insert_batch(batch.clone())
        .expect("training insert succeeds");

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let istore = IndexStore::new(store, "index".to_owned());
    let stream_batch = batch.clone();
    let (index, segments) = builder
        .build_with_chunk_flush(
            move || futures::stream::iter(vec![stream_batch.clone()]),
            istore,
            1,
        )
        .await
        .expect("chunk-flushed fresh build succeeds");

    // The returned in-memory index is header-only: the chunk flush already
    // moved every row into segment files, so no embedding is resident.
    let header = index.index_header();
    assert_eq!(header.dim, DIM);
    assert!(header.padded_dim >= DIM);
    assert_eq!(header.metric, Metric::L2);
    assert_eq!(header.total_bits, 7);
    for id in &ids {
        assert_eq!(
            index.fetch_embedding(id),
            None,
            "chunk-flushed index must not retain row payloads"
        );
    }

    // The actual pre-fix failure: empty clusters 1..=NLIST-1 have no v0 anchor.
    let anchored: BTreeSet<u32> = segments
        .iter()
        .filter(|segment| segment.segment_version == 0)
        .map(|segment| segment.cluster_id)
        .collect();
    assert_eq!(
        anchored,
        (0..NLIST as u32).collect::<BTreeSet<_>>(),
        "every cluster needs a v0 centroid anchor even when it is empty; \
         generated segments: {segments:?}"
    );

    assert_eq!(
        segments
            .iter()
            .filter(|segment| segment.segment_version == 0)
            .count(),
        NLIST,
        "each cluster must have exactly one v0, not merely an anchor set containing every cid",
    );

    // Anchors may be centroid-only, but every input row must still be covered
    // by exactly one segment (the empty anchors contribute zero rows).
    let total_vectors: usize = segments
        .iter()
        .map(|segment| segment.num_vectors as usize)
        .sum();
    assert_eq!(total_vectors, VECTORS);
}

fn degenerate_batch() -> (IdAndVecBatch, Vec<IndexKey>) {
    let identical = vec![1.5f32; DIM];
    let mut ids = Vec::with_capacity(VECTORS);
    let mut vectors = Vec::with_capacity(VECTORS * DIM);
    for index in 0..VECTORS {
        ids.push(key(index as u64));
        vectors.extend_from_slice(&identical);
    }
    (
        IdAndVecBatch {
            ids: ids.clone(),
            vectors,
        },
        ids,
    )
}

async fn build_streaming_degenerate(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
) -> (IvfRabitqIndex, Vec<SegmentEntry>, Vec<IndexKey>) {
    let (batch, ids) = degenerate_batch();
    let mut builder = IvfRabitqBuilder::new(
        DIM,
        NLIST,
        7,
        Metric::L2,
        RotatorType::FhtKacRotator,
        42,
        false,
        1,
    );
    builder
        .insert_batch(batch.clone())
        .expect("training insert succeeds");
    let stream_batch = batch;
    let (index, segments) = builder
        .build_with_chunk_flush(
            move || futures::stream::iter(vec![stream_batch.clone()]),
            IndexStore::new(store, prefix.to_owned()),
            1,
        )
        .await
        .expect("chunk-flushed fresh build succeeds");
    (index, segments, ids)
}

// A middle cluster-id gap must fail loading instead of silently compacting the
// cluster positions. The loader gains a contiguity check; before that fix this
// test fails because `IvfRabitqBuilder::load` returns Ok with shifted ids.
#[tokio::test]
async fn builder_load_rejects_middle_cluster_gap() {
    let mut centroids = Vec::with_capacity(NLIST);
    for cluster in 0..NLIST {
        let mut centroid = vec![0.25f32; DIM];
        centroid[0] = cluster as f32 * 10.0;
        centroids.push(centroid);
    }
    let mut data = Vec::with_capacity(NLIST * 2);
    let mut assignments = Vec::with_capacity(NLIST * 2);
    for cluster in 0..NLIST {
        for offset in 0..2usize {
            let mut vector = centroids[cluster].clone();
            vector[1] += offset as f32 * 0.01;
            data.push(vector);
            assignments.push(cluster);
        }
    }
    let index = IvfRabitqIndex::train_with_clusters(
        &data,
        &centroids,
        &assignments,
        7,
        Metric::L2,
        RotatorType::FhtKacRotator,
        42,
        false,
    )
    .expect("healthy four-cluster generation trains");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let istore = IndexStore::new(store, "static".to_owned());
    let (header, mut segments) = index
        .write_base_segments(&istore)
        .await
        .expect("every cluster gets a v0 base segment");
    assert_eq!(segments.len(), NLIST);
    for segment in &mut segments {
        segment.birth_version = 1;
    }

    let gapped: Vec<SegmentEntry> = segments
        .iter()
        .filter(|segment| segment.cluster_id != 1)
        .cloned()
        .collect();
    assert_eq!(gapped.len(), NLIST - 1);

    let loaded = IvfRabitqBuilder::load(&istore, &header, &gapped).await;
    assert!(
        loaded.is_err(),
        "a non-contiguous cluster-id set must be rejected instead of \
         silently shifting cluster positions; gapped cids: {:?}",
        gapped
            .iter()
            .map(|segment| segment.cluster_id)
            .collect::<Vec<_>>()
    );
}

// Streaming generation with empty anchors -> eager load -> append one key ->
// delta flush -> union -> fetch all keys -> encoded compaction accepts the
// union and keeps the same live row count.
#[tokio::test]
async fn streaming_anchors_roundtrip_through_delta_and_compaction() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (fresh, mut segments, ids) =
        build_streaming_degenerate(Arc::clone(&store), "source").await;
    let header = fresh.index_header();

    // The streaming child returns a header-only index: every payload already
    // lives in segment files.
    for id in &ids {
        assert_eq!(
            fresh.fetch_embedding(id),
            None,
            "streaming fresh index must not retain row payloads"
        );
    }
    for segment in &mut segments {
        segment.birth_version = 1;
    }

    let source = IndexStore::new(Arc::clone(&store), "source".to_owned());
    let empty = segments
        .iter()
        .filter(|entry| entry.num_vectors == 0)
        .collect::<Vec<_>>();
    assert_eq!(
        empty.len(),
        NLIST - 1,
        "degenerate input leaves three centroid-only anchors"
    );
    for anchor in empty {
        let (cid, centroid) =
            read_segment_centroid(&source, &anchor.segment_filename, header.padded_dim)
                .await
                .expect("empty anchor centroid is persisted and readable");
        assert_eq!(cid, anchor.cluster_id);
        assert_eq!(centroid.len(), header.padded_dim);
        assert!(centroid.iter().all(|value| value.is_finite()));
    }
    let mut loaded = IvfRabitqBuilder::load(&source, &header, &segments)
        .await
        .expect("anchor-padded streaming generation loads");
    assert_eq!(loaded.cluster_count(), NLIST);

    let new_key = key(VECTORS as u64 + 1);
    loaded
        .insert_batch(IdAndVecBatch {
            ids: vec![new_key.clone()],
            vectors: vec![1.5f32; DIM],
        })
        .expect("append one key");
    let (delta_header, mut delta_segments, inserted_keys) = loaded
        .flush_with_mutations(&source)
        .await
        .expect("delta flush writes the appended key");
    assert_eq!(delta_header, header);
    assert!(
        !delta_segments.is_empty(),
        "appending a new vector must write a delta"
    );
    assert!(
        delta_segments.iter().all(|entry| entry.num_vectors > 0),
        "fresh empty v0 padding must not turn clean clusters into empty delta writes"
    );
    assert!(inserted_keys.contains(&new_key));
    for segment in &mut delta_segments {
        segment.birth_version = 2;
    }

    // A delta segment must attach to the v0 anchor of its cluster id and keep
    // that anchor's centroid.
    for delta in &delta_segments {
        let anchor = segments
            .iter()
            .find(|segment| {
                segment.cluster_id == delta.cluster_id && segment.segment_version == 0
            })
            .expect("delta cluster keeps its v0 anchor");
        let (_, anchor_centroid) =
            read_segment_centroid(&source, &anchor.segment_filename, header.padded_dim)
                .await
                .expect("read anchor centroid");
        let (_, delta_centroid) =
            read_segment_centroid(&source, &delta.segment_filename, header.padded_dim)
                .await
                .expect("read delta centroid");
        assert_eq!(delta_centroid, anchor_centroid);
    }

    let mut union = segments;
    union.extend(delta_segments);
    let full = IvfRabitqIndex::load_from_segments(&source, &header, &union)
        .await
        .expect("union of anchors and deltas loads");
    for id in &ids {
        assert!(
            full.fetch_embedding(id).is_some(),
            "original key {id:?} must be fetchable after reload"
        );
    }
    assert!(full.fetch_embedding(&new_key).is_some());
    assert_eq!(full.live_len(), VECTORS + 1);

    let compacted_store = IndexStore::new(Arc::clone(&store), "compacted".to_owned());
    let compacted =
        compact_encoded_snapshot(&source, &compacted_store, &header, &union, None)
            .await
            .expect("encoded compaction accepts anchors plus delta segments");
    assert_eq!(compacted.stats.physical_before, VECTORS + 1);
    assert_eq!(compacted.stats.live_after, full.live_len());
    assert_eq!(compacted.stats.segments_after, NLIST);

    let reloaded = IvfRabitqIndex::load_from_segments(
        &compacted_store,
        &compacted.header,
        &compacted.segments,
    )
    .await
    .expect("compacted generation loads");
    for id in ids.iter().chain(std::iter::once(&new_key)) {
        assert!(
            reloaded.fetch_embedding(id).is_some(),
            "compacted key {id:?} must be fetchable"
        );
    }
}
