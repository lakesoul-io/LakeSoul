// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors
//! Catalog-free regressions for last-wins upserts and durable revision masks.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use lakesoul_vector::rabitq::mutation::{
    MutationBatch, MutationCheckpoint, MutationState, checkpoint_filename,
    delta_filename, load_state, write_checkpoint, write_delta,
};
use lakesoul_vector::{
    IdAndVecBatch, IndexHeader, IndexKey, IndexStore, IvfRabitqBuilder, IvfRabitqIndex,
    Metric, RotatorType, SearchParams, SegmentEntry,
};
use object_store::memory::InMemory;

const DIM: usize = 8;
const ANCHORS_PER_CLUSTER: usize = 5;

fn key(id: u64) -> IndexKey {
    IndexKey::new(id.to_le_bytes())
}

fn point(cluster: usize, offset: f32) -> Vec<f32> {
    let (x, y) = [(-32.0, -32.0), (32.0, 32.0), (-32.0, 32.0), (32.0, -32.0)][cluster];
    vec![
        x + offset,
        y - offset * 0.5,
        offset * 0.25,
        0.125,
        -offset * 0.125,
        0.25,
        offset * 0.5,
        -0.125,
    ]
}

fn batch(rows: &[(u64, Vec<f32>)]) -> IdAndVecBatch {
    IdAndVecBatch {
        ids: rows.iter().map(|(id, _)| key(*id)).collect(),
        vectors: rows
            .iter()
            .flat_map(|(_, vector)| vector.iter().copied())
            .collect(),
    }
}

struct Fixture {
    store: IndexStore,
    header: IndexHeader,
    segments: Vec<SegmentEntry>,
    expected_keys: BTreeSet<IndexKey>,
}

impl Fixture {
    async fn new(nlist: usize) -> Self {
        let store = IndexStore::new(Arc::new(InMemory::new()), "upserts".to_string());
        let rows: Vec<_> = (0..nlist)
            .flat_map(|cluster| {
                (0..ANCHORS_PER_CLUSTER).map(move |slot| {
                    (
                        (cluster * ANCHORS_PER_CLUSTER + slot) as u64,
                        point(cluster, (slot as f32 - 2.0) * 0.25),
                    )
                })
            })
            .collect();
        // Fixed seed, tiny separated anchors, and the existing precise 7-bit
        // configuration. No random input or alternative quantization path.
        let mut builder = IvfRabitqBuilder::new(
            DIM,
            nlist,
            7,
            Metric::L2,
            RotatorType::FhtKacRotator,
            42,
            false,
            0,
        );
        let anchors = batch(&rows);
        builder.insert_batch(anchors.clone()).unwrap();
        let index = builder
            .build(|| futures::stream::iter([anchors.clone()]))
            .await
            .unwrap();
        assert_eq!(index.cluster_count(), nlist);
        let (header, mut segments) = index.write_base_segments(&store).await.unwrap();
        assert_eq!(segments.len(), nlist);
        assert_eq!(
            segments
                .iter()
                .map(|segment| segment.num_vectors as usize)
                .sum::<usize>(),
            rows.len(),
            "KMeans may distribute the anchors unevenly but must retain every row"
        );
        for segment in &mut segments {
            // The catalog normally supplies the global birth revision.
            segment.birth_version = 1;
        }
        Self {
            store,
            header,
            segments,
            expected_keys: rows.iter().map(|(id, _)| key(*id)).collect(),
        }
    }

    async fn append(
        &mut self,
        batches: Vec<IdAndVecBatch>,
        revision: u64,
    ) -> Vec<IndexKey> {
        let mut builder =
            IvfRabitqBuilder::load(&self.store, &self.header, &self.segments)
                .await
                .unwrap();
        for batch in batches {
            builder.insert_batch(batch).unwrap();
        }
        let (header, mut segments, keys) =
            builder.flush_with_mutations(&self.store).await.unwrap();
        assert_eq!(
            header, self.header,
            "incremental writes retain quantization"
        );
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        for segment in &mut segments {
            segment.birth_version = revision;
        }
        self.segments.extend(segments);
        self.expected_keys.extend(keys.iter().cloned());
        keys
    }

    async fn load(&self, state: Option<&MutationState>) -> IvfRabitqIndex {
        IvfRabitqIndex::load_from_segments_with_mutations(
            &self.store,
            &self.header,
            &self.segments,
            state,
        )
        .await
        .unwrap()
    }

    async fn reference(&self, rows: &[(u64, Vec<f32>)]) -> IvfRabitqIndex {
        // Insert each expected newest vector once using the very same trained
        // centroids and quantization. Load only these reference delta segments
        // so existing copies cannot affect the reference scores/reconstruction.
        let mut builder =
            IvfRabitqBuilder::load(&self.store, &self.header, &self.segments)
                .await
                .unwrap();
        builder.insert_batch(batch(rows)).unwrap();
        let (header, segments) = builder.flush(&self.store).await.unwrap();
        assert_eq!(header, self.header);
        IvfRabitqIndex::load_from_segments(&self.store, &header, &segments)
            .await
            .unwrap()
    }

    async fn mutation(
        &self,
        revision: u64,
        parent: Option<String>,
        keys: Vec<IndexKey>,
    ) -> String {
        let filename = delta_filename(1, &format!("revision-{revision}"));
        write_delta(
            &self.store,
            &filename,
            &MutationBatch::new(revision, parent, keys),
        )
        .await
        .unwrap();
        filename
    }

    fn assert_live_keys(&self, index: &IvfRabitqIndex) {
        assert_eq!(
            index.live_len(),
            self.expected_keys.len(),
            "one live record per PK"
        );
        // Request more than the physical count and probe every cluster so a
        // stale duplicate cannot hide behind ANN pruning or top-k truncation.
        for query in [point(0, 0.0), point(index.cluster_count() - 1, 1.0)] {
            let hits = index
                .search(
                    &query,
                    SearchParams::new(index.len() + 1, index.cluster_count()),
                )
                .unwrap();
            let ids: BTreeSet<_> = hits.iter().map(|hit| hit.id.clone()).collect();
            assert_eq!(hits.len(), ids.len(), "search returned duplicate live PKs");
            assert_eq!(
                ids, self.expected_keys,
                "all and only current keys are visible"
            );
        }
    }
}

fn assert_latest(
    index: &IvfRabitqIndex,
    reference: &IvfRabitqIndex,
    id: u64,
    newest: &[f32],
    revision: u64,
) {
    let filter = HashSet::from([key(id)]);
    let search = |index: &IvfRabitqIndex| {
        index
            .search_filtered(
                newest,
                SearchParams::new(index.len() + 1, index.cluster_count()),
                &filter,
            )
            .unwrap()
    };
    let hits = search(index);
    assert_eq!(hits.len(), 1, "PK {id} must have exactly one live vector");
    assert_eq!(
        hits[0].birth_version, revision,
        "PK {id} uses its newest revision"
    );
    let expected = search(reference);
    assert_eq!(expected.len(), 1);
    assert!(hits[0].score.is_finite() && expected[0].score.is_finite());
    assert_eq!(
        hits[0].score, expected[0].score,
        "PK {id} must match the same vector inserted once, independent of quantization error"
    );
}

fn assert_reconstructed(index: &IvfRabitqIndex, reference: &IvfRabitqIndex, id: u64) {
    // Compare identical quantization inputs, without assuming an unsupported
    // bound on the loss between an original and reconstructed embedding.
    let actual = index
        .fetch_embedding(&key(id))
        .expect("new key is fetchable");
    let expected = reference
        .fetch_embedding(&key(id))
        .expect("reference key is fetchable");
    assert!(actual.iter().all(|value| value.is_finite()));
    assert_eq!(
        actual, expected,
        "PK {id} reconstructs the vector inserted once"
    );
}

#[tokio::test]
async fn same_batch_duplicate_pk_keeps_last_vector() {
    for nlist in [2, 4] {
        let mut fixture = Fixture::new(nlist).await;
        let newest = point(nlist - 1, 1.5);
        let rows = vec![
            (100, point(0, -1.5)),
            (101, point(0, 1.25)),
            (100, point(0, 0.75)),
            (100, newest.clone()),
        ];
        let keys = fixture.append(vec![batch(&rows)], 2).await;
        assert_eq!(keys, vec![key(100), key(101)]);
        let state =
            MutationState::new(2, 1, keys.into_iter().map(|key| (key, 2)).collect());
        let index = fixture.load(Some(&state)).await;
        fixture.assert_live_keys(&index);
        let reference = fixture.reference(&[(100, newest.clone())]).await;
        assert_latest(&index, &reference, 100, &newest, 2);
        assert_reconstructed(&index, &reference, 100);
    }
}

#[tokio::test]
async fn same_builder_cross_batch_duplicate_pk_keeps_last_vector() {
    for nlist in [2, 4] {
        // Exercise same-cluster replacement and moves in both directions;
        // cluster traversal order must never determine which vector survives.
        for changes_cluster in [false, true] {
            let mut fixture = Fixture::new(nlist).await;
            let destinations = if changes_cluster {
                [nlist - 1, 0]
            } else {
                [0, nlist - 1]
            };
            let newest = [point(destinations[0], 1.5), point(destinations[1], -1.5)];
            let base = fixture.load(None).await;
            for (source, destination) in [0, nlist - 1].into_iter().zip(destinations) {
                let before = base.select_clusters(&point(source, 0.0), 1).unwrap();
                let after = base.select_clusters(&point(destination, 0.0), 1).unwrap();
                assert_eq!(
                    before == after,
                    !changes_cluster,
                    "fixture cluster assignment"
                );
            }
            let keys = fixture
                .append(
                    vec![
                        batch(&[(100, point(0, 0.75)), (101, point(nlist - 1, -0.75))]),
                        batch(&[(101, newest[1].clone()), (100, newest[0].clone())]),
                    ],
                    2,
                )
                .await;
            assert_eq!(keys, vec![key(100), key(101)]);
            let state =
                MutationState::new(2, 1, keys.into_iter().map(|key| (key, 2)).collect());
            let index = fixture.load(Some(&state)).await;
            fixture.assert_live_keys(&index);
            let reference = fixture
                .reference(&[(100, newest[0].clone()), (101, newest[1].clone())])
                .await;
            for (id, newest) in [100, 101].into_iter().zip(&newest) {
                assert_latest(&index, &reference, id, newest, 2);
                assert_reconstructed(&index, &reference, id);
            }
        }
    }
}

#[tokio::test]
async fn nonaligned_commits_mask_old_clusters_and_allow_delete_reinsert() {
    for nlist in [2, 4] {
        let mut fixture = Fixture::new(nlist).await;
        let mut head = None;
        for (step, size) in [1usize, 31, 33].into_iter().enumerate() {
            let revision = step as u64 + 2;
            let destination = if step % 2 == 0 { nlist - 1 } else { 0 };
            let newest = point(destination, 1.75);
            let mut rows: Vec<_> = (0..size - 1)
                .map(|i| {
                    (
                        1000 + revision * 100 + i as u64,
                        point(destination, 2.0 + i as f32 * 0.125),
                    )
                })
                .collect();
            rows.push((0, newest.clone()));
            let previous_segments = fixture.segments.len();
            let keys = fixture.append(vec![batch(&rows)], revision).await;
            let added = &fixture.segments[previous_segments..];
            assert_eq!(added.len(), 1, "each tiny delta targets one cluster");
            assert_eq!(added[0].num_vectors as usize, size);
            assert_ne!(size % 32, 0);
            head = Some(fixture.mutation(revision, head, keys).await);
            let state =
                load_state(&fixture.store, head.as_deref(), step as u32 + 1, revision)
                    .await
                    .unwrap();
            assert_eq!(state.latest_revision(&key(0)), Some(revision));
            assert!(!state.is_valid(&key(0), revision - 1));
            assert!(state.is_valid(&key(0), revision));
            let index = fixture.load(Some(&state)).await;
            fixture.assert_live_keys(&index);
            let reference = fixture.reference(&[(0, newest.clone())]).await;
            assert_latest(&index, &reference, 0, &newest, revision);
        }
        // A delete-only sidecar masks every old cluster without adding a segment.
        let segment_count = fixture.segments.len();
        head = Some(fixture.mutation(5, head, vec![key(0), key(0)]).await);
        fixture.expected_keys.remove(&key(0));
        let deleted = load_state(&fixture.store, head.as_deref(), 4, 5)
            .await
            .unwrap();
        let index = fixture.load(Some(&deleted)).await;
        fixture.assert_live_keys(&index);
        assert_eq!(fixture.segments.len(), segment_count);
        assert!(index.fetch_embedding(&key(0)).is_none());

        let newest = point(nlist - 1, -1.75);
        let keys = fixture.append(vec![batch(&[(0, newest.clone())])], 6).await;
        head = Some(fixture.mutation(6, head, keys).await);
        let state = load_state(&fixture.store, head.as_deref(), 5, 6)
            .await
            .unwrap();
        let index = fixture.load(Some(&state)).await;
        fixture.assert_live_keys(&index);
        let reference = fixture.reference(&[(0, newest.clone())]).await;
        assert_latest(&index, &reference, 0, &newest, 6);
    }
}

#[tokio::test]
async fn checkpoint_duplicate_keys_merge_sorted_latest_revision_state() {
    let store = IndexStore::new(Arc::new(InMemory::new()), "mutations".to_string());
    let duplicate_entries = vec![
        (key(3), 6),
        (key(1), 2),
        (key(2), 4),
        (key(1), 5),
        (key(3), 1),
    ];
    let checkpoint = MutationCheckpoint::new(6, duplicate_entries.clone());
    let mut state = MutationState::new(6, 1, duplicate_entries);
    assert_eq!(
        checkpoint.entries,
        vec![(key(1), 5), (key(2), 4), (key(3), 6)]
    );
    assert_eq!(state.entries(), checkpoint.entries.as_slice());
    let checkpoint_key = checkpoint_filename(1, "initial");
    write_checkpoint(&store, &checkpoint_key, &checkpoint)
        .await
        .unwrap();

    let mut head = checkpoint_key;
    for (revision, ids) in [(9, vec![4, 2, 1, 2]), (12, vec![3, 2, 3])] {
        let keys: Vec<_> = ids.into_iter().map(key).collect();
        state.apply_delta(revision, &keys);
        let filename = delta_filename(1, &format!("delta-{revision}"));
        write_delta(
            &store,
            &filename,
            &MutationBatch::new(revision, Some(head), keys),
        )
        .await
        .unwrap();
        head = filename;
    }
    let loaded = load_state(&store, Some(&head), 3, 12).await.unwrap();
    let expected = vec![(key(1), 9), (key(2), 12), (key(3), 12), (key(4), 9)];
    assert_eq!(state.entries(), expected.as_slice());
    assert_eq!(loaded.entries(), expected.as_slice());
    assert_eq!(
        (loaded.revision(), loaded.records(), loaded.entry_count()),
        (12, 3, 4)
    );
    assert!(
        loaded
            .entries()
            .windows(2)
            .all(|pair| pair[0].0 < pair[1].0)
    );
    assert!(loaded.is_valid(&key(99), 0), "unmutated keys stay visible");
    for (key, revision) in &expected {
        assert_eq!(loaded.latest_revision(key), Some(*revision));
        assert!(!loaded.is_valid(key, revision - 1));
        assert!(loaded.is_valid(key, *revision));
        assert!(loaded.is_valid(key, revision + 1));
    }

    let compacted_key = checkpoint_filename(1, "merged");
    write_checkpoint(
        &store,
        &compacted_key,
        &MutationCheckpoint::new(12, loaded.entries().to_vec()),
    )
    .await
    .unwrap();
    let compacted = load_state(&store, Some(&compacted_key), 1, 12)
        .await
        .unwrap();
    assert_eq!(compacted.entries(), loaded.entries());
    assert_eq!((compacted.revision(), compacted.records()), (12, 1));
}
