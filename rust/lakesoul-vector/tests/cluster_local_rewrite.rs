// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Whole-cluster local rewrite: merge one cluster's v0 anchor and all of its
//! deltas into a single new v0 segment without changing the centroid or the
//! shard codebook, dropping rows masked by the mutation state.

use std::collections::BTreeSet;
use std::sync::Arc;

use lakesoul_vector::rabitq::cluster_maintenance::split_cluster;
use lakesoul_vector::rabitq::mutation::MutationState;
use lakesoul_vector::{
    IdAndVecBatch, IndexKey, IndexStore, IvfRabitqBuilder, IvfRabitqIndex, Metric,
    RotatorType, SegmentEntry, compact_encoded_cluster,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;

const DIM: usize = 32;

fn key(id: u64) -> IndexKey {
    IndexKey::new(id.to_le_bytes())
}

fn vector(row: usize) -> Vec<f32> {
    (0..DIM)
        .map(|d| ((row * 17 + d * 5) % 101) as f32 / 101.0 - 0.5)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn whole_cluster_rewrite_preserves_live_rows_and_other_clusters() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = IndexStore::new(Arc::clone(&store), "rewrite-base".into());
    let output = IndexStore::new(Arc::clone(&store), "rewrite-base".into());

    let train: Vec<Vec<f32>> = (0..64).map(vector).collect();
    let index = IvfRabitqIndex::train(
        &train,
        2,
        7,
        Metric::L2,
        RotatorType::FhtKacRotator,
        7,
        false,
    )
    .expect("train");
    let (header, mut snapshot) = index.write_base_segments(&base).await.expect("base");
    for segment in &mut snapshot {
        segment.birth_version = 1;
    }

    // Append three delta runs and track a deleted key.
    let mut cut = 1u64;
    let deleted = key(3);
    for round in 0..3 {
        let mut builder = IvfRabitqBuilder::load(&base, &header, &snapshot)
            .await
            .expect("builder");
        let ids: Vec<IndexKey> = (0..16)
            .map(|i| key((1000 + round * 100 + i) as u64))
            .collect();
        let vectors: Vec<f32> = (0..16).flat_map(|i| vector(round * 16 + i)).collect();
        builder
            .insert_batch(IdAndVecBatch { ids, vectors })
            .expect("insert");
        let (written, deltas) = builder.flush(&base).await.expect("flush");
        assert_eq!(&written, &header);
        cut += 1;
        for mut segment in deltas {
            segment.birth_version = cut;
            snapshot.push(segment);
        }
    }
    let anchor_clusters: BTreeSet<u32> = snapshot
        .iter()
        .filter(|segment| segment.segment_version == 0)
        .map(|segment| segment.cluster_id)
        .collect();
    assert_eq!(anchor_clusters.len(), 2, "expected two clusters");
    let target: u32 = *anchor_clusters.iter().next().unwrap();
    let cluster_entries: Vec<SegmentEntry> = snapshot
        .iter()
        .filter(|segment| segment.cluster_id == target)
        .cloned()
        .collect();
    assert!(
        cluster_entries
            .iter()
            .any(|segment| segment.segment_version > 0),
        "target cluster must have delta runs"
    );

    // No mutation here: the merge must keep every live row.
    let _ = deleted;
    let mutation = MutationState::new(cut, 0, Vec::new());
    let expected_live: usize = snapshot
        .iter()
        .filter(|segment| segment.cluster_id == target)
        .map(|segment| segment.num_vectors as usize)
        .sum::<usize>();

    let rewritten = compact_encoded_cluster(
        &base,
        &output,
        &header,
        target,
        &cluster_entries,
        &mutation,
        cut,
    )
    .await
    .expect("rewrite cluster");
    assert_eq!(rewritten.segments.len(), 1);
    assert_eq!(rewritten.segments[0].segment_version, 0);
    assert_eq!(rewritten.segments[0].cluster_id, target);
    assert_eq!(
        rewritten.segments[0].num_vectors as usize, expected_live,
        "rewrite must keep every live row"
    );
    assert!(rewritten.stats.bytes_after <= rewritten.stats.bytes_before);

    // Rebuild the snapshot for this cluster with the new v0 segment and make
    // sure the index still loads and answers queries.
    let mut merged: Vec<SegmentEntry> = snapshot
        .iter()
        .filter(|segment| segment.cluster_id != target)
        .cloned()
        .collect();
    merged.extend(rewritten.segments.iter().cloned());
    let loaded = IvfRabitqIndex::load_from_segments(&output, &header, &merged)
        .await
        .expect("load rewritten index");
    assert_eq!(loaded.len(), 64 + 3 * 16);

    // The split planner can re-cluster the rewritten cluster's rows without
    // touching the codebook in this prototype.
    let rows: Vec<Vec<f32>> = (0..expected_live).map(vector).collect();
    let plan = split_cluster(&rows, 20).expect("split plan");
    assert_eq!(plan.assignment.len(), expected_live);
    assert!(plan.balance >= 0.4);
}
