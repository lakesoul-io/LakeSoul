// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! `fetch_embedding` must find the first mutation-valid physical copy of a key.

use std::sync::Arc;

use lakesoul_vector::rabitq::mutation::MutationState;
use lakesoul_vector::{
    IdAndVecBatch, IndexKey, IndexStore, IvfRabitqBuilder, IvfRabitqIndex, Metric,
    RotatorType, SegmentEntry,
};
use object_store::memory::InMemory;

const DIM: usize = 33;

fn key(id: u64) -> IndexKey {
    IndexKey::new(id.to_le_bytes())
}

fn vector(id: usize, center: f32) -> Vec<f32> {
    (0..DIM)
        .map(|dimension| {
            center + id as f32 * 0.017 + ((id * 11 + dimension * 7) % 31) as f32 * 0.004
        })
        .collect()
}

struct Fixture {
    store: IndexStore,
    header: lakesoul_vector::IndexHeader,
    segments: Vec<SegmentEntry>,
}

impl Fixture {
    async fn one_cluster(total_bits: usize, metric: Metric) -> Self {
        let data = [
            vector(0, 0.0),
            vector(1, 0.0),
            vector(2, 0.0),
            vector(3, 0.0),
        ];
        let assignments = [0usize; 4];
        let trained = IvfRabitqIndex::train_with_clusters(
            &data,
            &[vec![0.0; DIM]],
            &assignments,
            total_bits,
            metric,
            RotatorType::FhtKacRotator,
            42,
            false,
        )
        .unwrap();
        let store = IndexStore::new(Arc::new(InMemory::new()), "fetch-embedding".into());
        let (header, mut segments) = trained.write_base_segments(&store).await.unwrap();
        for segment in &mut segments {
            segment.birth_version = 1;
        }
        Self {
            store,
            header,
            segments,
        }
    }

    async fn update(&mut self, id: u64, row: Vec<f32>, birth: u64) -> Vec<SegmentEntry> {
        let mut builder =
            IvfRabitqBuilder::load(&self.store, &self.header, &self.segments)
                .await
                .unwrap();
        builder
            .insert_batch(IdAndVecBatch {
                ids: vec![key(id)],
                vectors: row,
            })
            .unwrap();
        let (_, mut delta) = builder.flush(&self.store).await.unwrap();
        assert_eq!(delta.len(), 1);
        assert_eq!(delta[0].cluster_id, 0);
        for segment in &mut delta {
            segment.birth_version = birth;
        }
        self.segments.extend(delta.iter().cloned());
        delta
    }
}

#[tokio::test]
async fn same_cluster_updates_return_first_valid_copy_and_all_invalid_returns_none() {
    for total_bits in [1, 3, 7] {
        for metric in [Metric::L2, Metric::InnerProduct] {
            let mut fixture = Fixture::one_cluster(total_bits, metric).await;
            let initial = IvfRabitqIndex::load_from_segments(
                &fixture.store,
                &fixture.header,
                &fixture.segments,
            )
            .await
            .unwrap();
            let legacy_first = initial.fetch_embedding(&key(0)).unwrap();

            for (revision, offset) in [(2u64, 1.25), (3, -3.5), (4, 6.75)] {
                let inserted = vector(revision as usize * 3, offset);
                let latest_segments = fixture.update(0, inserted, revision).await;
                let state = MutationState::new(
                    revision,
                    revision as u32 - 1,
                    vec![(key(0), revision)],
                );
                let actual = IvfRabitqIndex::load_from_segments_with_mutations(
                    &fixture.store,
                    &fixture.header,
                    &fixture.segments,
                    Some(&state),
                )
                .await
                .unwrap();
                let reference = IvfRabitqIndex::load_from_segments(
                    &fixture.store,
                    &fixture.header,
                    &latest_segments,
                )
                .await
                .unwrap();
                let fetched = actual.fetch_embedding(&key(0)).unwrap_or_else(|| {
                    panic!("live same-cluster copy was hidden at bits={total_bits} metric={metric:?} revision={revision}")
                });
                assert_eq!(fetched.len(), DIM);
                assert!(fetched.iter().all(|value| value.is_finite()));
                assert_eq!(fetched, reference.fetch_embedding(&key(0)).unwrap());
                assert_eq!(actual.live_len(), 4);
                let unmasked = IvfRabitqIndex::load_from_segments(
                    &fixture.store,
                    &fixture.header,
                    &fixture.segments,
                )
                .await
                .unwrap();
                assert_eq!(unmasked.fetch_embedding(&key(0)).unwrap(), legacy_first);
            }

            // Multiple later copies may all be valid. Lookup still takes the
            // first valid physical row, rather than choosing the newest birth.
            let first_update_state = MutationState::new(2, 1, vec![(key(0), 2)]);
            let first_valid = IvfRabitqIndex::load_from_segments_with_mutations(
                &fixture.store,
                &fixture.header,
                &fixture.segments,
                Some(&first_update_state),
            )
            .await
            .unwrap();
            let first_update = IvfRabitqIndex::load_from_segments(
                &fixture.store,
                &fixture.header,
                &fixture.segments[1..2],
            )
            .await
            .unwrap();
            assert_eq!(
                first_valid.fetch_embedding(&key(0)),
                first_update.fetch_embedding(&key(0))
            );
            assert!(first_valid.fetch_embedding(&key(9999)).is_none());

            let deleted = MutationState::new(5, 4, vec![(key(0), 5)]);
            let all_invalid = IvfRabitqIndex::load_from_segments_with_mutations(
                &fixture.store,
                &fixture.header,
                &fixture.segments,
                Some(&deleted),
            )
            .await
            .unwrap();
            assert!(all_invalid.fetch_embedding(&key(0)).is_none());
            assert_eq!(all_invalid.live_len(), 3);

            // A later reinsertion is again the first valid physical copy.
            let reinserted = fixture.update(0, vector(97, -8.25), 6).await;
            let reinsert_state = MutationState::new(6, 5, vec![(key(0), 6)]);
            let visible = IvfRabitqIndex::load_from_segments_with_mutations(
                &fixture.store,
                &fixture.header,
                &fixture.segments,
                Some(&reinsert_state),
            )
            .await
            .unwrap();
            let reference = IvfRabitqIndex::load_from_segments(
                &fixture.store,
                &fixture.header,
                &reinserted,
            )
            .await
            .unwrap();
            assert_eq!(
                visible.fetch_embedding(&key(0)),
                reference.fetch_embedding(&key(0))
            );
            assert_eq!(visible.live_len(), 4);
            // No mutation state retains the documented first physical copy.
            assert_eq!(initial.fetch_embedding(&key(0)).unwrap(), legacy_first);
        }
    }
}

#[tokio::test]
async fn invalid_earlier_cluster_does_not_hide_a_later_live_copy() {
    let data = [
        vector(0, -20.0),
        vector(1, -19.0),
        vector(2, 20.0),
        vector(3, 21.0),
    ];
    let trained = IvfRabitqIndex::train_with_clusters(
        &data,
        &[vec![-20.0; DIM], vec![20.0; DIM]],
        &[0usize, 0, 1, 1],
        3,
        Metric::L2,
        RotatorType::FhtKacRotator,
        42,
        false,
    )
    .unwrap();
    let store = IndexStore::new(Arc::new(InMemory::new()), "fetch-cross-cluster".into());
    let (header, mut segments) = trained.write_base_segments(&store).await.unwrap();
    for segment in &mut segments {
        segment.birth_version = 1;
    }
    let inserted = vector(33, 20.5);
    let mut builder = IvfRabitqBuilder::load(&store, &header, &segments)
        .await
        .unwrap();
    builder
        .insert_batch(IdAndVecBatch {
            ids: vec![key(0)],
            vectors: inserted.clone(),
        })
        .unwrap();
    let (_, mut delta) = builder.flush(&store).await.unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].cluster_id, 1);
    delta[0].birth_version = 2;
    let mut snapshot = segments;
    snapshot.extend(delta.iter().cloned());
    let mutations = MutationState::new(2, 1, vec![(key(0), 2)]);
    let visible = IvfRabitqIndex::load_from_segments_with_mutations(
        &store,
        &header,
        &snapshot,
        Some(&mutations),
    )
    .await
    .unwrap();
    let reference = IvfRabitqIndex::load_from_segments(&store, &header, &delta)
        .await
        .unwrap();
    assert_eq!(
        visible.fetch_embedding(&key(0)),
        reference.fetch_embedding(&key(0))
    );
}
