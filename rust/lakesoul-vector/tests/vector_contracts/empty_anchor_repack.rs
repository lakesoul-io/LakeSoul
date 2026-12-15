// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Empty centroid anchors must not shift nonempty segment offsets during repack.
//! This uses only vector-index APIs and in-memory object stores.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use lakesoul_vector::rabitq::mutation::MutationState;
use lakesoul_vector::rabitq::segment::{ClusterSegmentData, read_segment_full};
use lakesoul_vector::{
    IdAndVecBatch, IndexKey, IndexStore, IvfRabitqBuilder, IvfRabitqIndex, LazyIvfIndex,
    Metric, RotatorType, SearchParams, SearchResult, SegmentEntry,
    compact_encoded_snapshot,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;

const DIM: usize = 33;
const FIRST_BIRTH: u64 = 11;
const LAST_BIRTH: u64 = 21;

fn key(id: usize) -> IndexKey {
    IndexKey::new(id.to_le_bytes())
}

fn vector(row: usize) -> Vec<f32> {
    (0..DIM)
        .map(|d| 2.0 + row as f32 * 0.031 + ((row * 11 + d * 7) % 29) as f32 * 0.009)
        .collect()
}

fn signature(hits: Vec<SearchResult>) -> BTreeMap<(IndexKey, u32, u64), u32> {
    let mut result = BTreeMap::new();
    for hit in hits {
        assert!(
            result
                .insert(
                    (hit.id, hit.version, hit.birth_version),
                    hit.score.to_bits(),
                )
                .is_none()
        );
    }
    result
}

fn assert_packed_rows(actual: &ClusterSegmentData, reference: &ClusterSegmentData) {
    assert_eq!(actual.ids, reference.ids, "physical row order");
    assert_eq!(
        actual.batch_data, reference.batch_data,
        "FastScan codes/factors"
    );
    assert_eq!(actual.ex_codes_packed, reference.ex_codes_packed);
    let bits = |values: &[f32]| {
        values
            .iter()
            .map(|value| value.to_bits())
            .collect::<Vec<_>>()
    };
    assert_eq!(bits(&actual.f_add_ex), bits(&reference.f_add_ex));
    assert_eq!(bits(&actual.f_rescale_ex), bits(&reference.f_rescale_ex));
    assert_eq!(bits(&actual.delta), bits(&reference.delta));
    assert_eq!(bits(&actual.vl), bits(&reference.vl));
}

async fn append(
    store: &IndexStore,
    header: &lakesoul_vector::IndexHeader,
    snapshot: &mut Vec<SegmentEntry>,
    ids: Vec<IndexKey>,
    vectors: Vec<f32>,
    birth: u64,
) -> Vec<SegmentEntry> {
    let count = ids.len();
    let mut builder = IvfRabitqBuilder::load(store, header, snapshot)
        .await
        .unwrap();
    builder
        .insert_batch(IdAndVecBatch { ids, vectors })
        .unwrap();
    let (written_header, mut delta) = builder.flush(store).await.unwrap();
    assert_eq!(&written_header, header);
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].num_vectors as usize, count);
    for segment in &mut delta {
        segment.birth_version = birth;
    }
    snapshot.extend(delta.iter().cloned());
    delta
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_dead_anchor_then_two_nonaligned_appends_preserve_rows_and_revisions() {
    for total_bits in [1, 3, 7] {
        for metric in [Metric::L2, Metric::InnerProduct] {
            let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let source = IndexStore::new(Arc::clone(&shared), "source".into());
            let output =
                IndexStore::new(Arc::clone(&shared), "empty-then-appends".into());
            let data = vec![vector(0), vector(1)];
            let trained = IvfRabitqIndex::train_with_clusters(
                &data,
                &[vec![2.0; DIM]],
                &[0, 0],
                total_bits,
                metric,
                RotatorType::FhtKacRotator,
                42,
                false,
            )
            .unwrap();
            let (header, mut original) =
                trained.write_base_segments(&source).await.unwrap();
            assert_eq!(header.dim, DIM);
            assert!(header.padded_dim >= DIM);
            for segment in &mut original {
                segment.birth_version = 1;
            }
            let all_dead = MutationState::new(2, 1, vec![(key(0), 2), (key(1), 2)]);
            let compacted = compact_encoded_snapshot(
                &source,
                &output,
                &header,
                &original,
                Some(&all_dead),
            )
            .await
            .unwrap();
            assert_eq!(compacted.stats.physical_before, 2);
            assert_eq!(compacted.stats.live_after, 0);
            assert_eq!(compacted.header, header);
            assert_eq!(compacted.segments.len(), 1);
            assert_eq!(compacted.segments[0].segment_version, 0);
            assert_eq!(compacted.segments[0].num_vectors, 0);
            let mut snapshot = compacted.segments;
            snapshot[0].birth_version = 1;
            let empty = IvfRabitqIndex::load_from_segments(&output, &header, &snapshot)
                .await
                .unwrap();
            assert_eq!(empty.len(), 0);
            assert_eq!(empty.live_len(), 0);

            let first_ids: Vec<_> = (100..133).map(key).collect();
            let first = append(
                &output,
                &header,
                &mut snapshot,
                first_ids.clone(),
                (0..33).flat_map(|row| vector(row + 3)).collect(),
                FIRST_BIRTH,
            )
            .await;
            assert_eq!(first[0].segment_version, 1);
            // Empty v0 plus one delta follows the aligned-concat fast path.
            let once = IvfRabitqIndex::load_from_segments(&output, &header, &snapshot)
                .await
                .unwrap();
            assert_eq!(once.len(), 33);
            let last_vector = vector(71);
            let last = append(
                &output,
                &header,
                &mut snapshot,
                vec![key(100)],
                last_vector.clone(),
                LAST_BIRTH,
            )
            .await;
            assert_eq!(last[0].segment_version, 2);
            assert_eq!(
                snapshot
                    .iter()
                    .map(|entry| entry.num_vectors)
                    .collect::<Vec<_>>(),
                vec![0, 33, 1]
            );

            // Now the non-last 33-row delta forces repacking. Previously the
            // first offset selected the retained empty v0 payload and panicked.
            let merged = IvfRabitqIndex::load_from_segments(&output, &header, &snapshot)
                .await
                .unwrap();
            assert_eq!(merged.len(), 34);
            assert_eq!(merged.live_len(), 34);
            let deltas: Vec<_> = first.iter().chain(&last).cloned().collect();
            let reference = IvfRabitqIndex::load_from_segments(&output, &header, &deltas)
                .await
                .unwrap();
            let merged_store = IndexStore::new(Arc::clone(&shared), "merged-rows".into());
            let reference_store =
                IndexStore::new(Arc::clone(&shared), "reference-rows".into());
            let (_, merged_entries) =
                merged.write_base_segments(&merged_store).await.unwrap();
            let (_, reference_entries) = reference
                .write_base_segments(&reference_store)
                .await
                .unwrap();
            let merged_rows =
                read_segment_full(&merged_store, &merged_entries[0].segment_filename)
                    .await
                    .unwrap();
            let reference_rows = read_segment_full(
                &reference_store,
                &reference_entries[0].segment_filename,
            )
            .await
            .unwrap();
            let expected_ids: Vec<_> = first_ids.into_iter().chain([key(100)]).collect();
            assert_eq!(merged_rows.ids, expected_ids);
            assert_packed_rows(&merged_rows, &reference_rows);

            let queries = [vector(4), last_vector];
            for query in &queries {
                let actual =
                    signature(merged.search(query, SearchParams::new(35, 1)).unwrap());
                let expected =
                    signature(reference.search(query, SearchParams::new(35, 1)).unwrap());
                assert_eq!(actual, expected, "bits={total_bits}, metric={metric:?}");
                for id in 100..133 {
                    assert!(actual.contains_key(&(key(id), 1, FIRST_BIRTH)));
                }
                assert!(actual.contains_key(&(key(100), 2, LAST_BIRTH)));
            }

            // Global births, independent of segment versions, choose the new
            // key100 copy and delete key101 without reviving compacted rows.
            let mutations =
                MutationState::new(22, 2, vec![(key(100), LAST_BIRTH), (key(101), 22)]);
            let visible = IvfRabitqIndex::load_from_segments_with_mutations(
                &output,
                &header,
                &snapshot,
                Some(&mutations),
            )
            .await
            .unwrap();
            assert_eq!(visible.len(), 34);
            assert_eq!(visible.live_len(), 32);
            assert!(visible.fetch_embedding(&key(0)).is_none());
            assert!(visible.fetch_embedding(&key(1)).is_none());
            assert!(visible.fetch_embedding(&key(101)).is_none());
            let newest = IvfRabitqIndex::load_from_segments(&output, &header, &last)
                .await
                .unwrap();
            assert_eq!(
                signature(
                    visible
                        .search_filtered(
                            &queries[1],
                            SearchParams::new(35, 1),
                            &HashSet::from([key(100)]),
                        )
                        .unwrap()
                ),
                signature(
                    newest
                        .search(&queries[1], SearchParams::new(35, 1))
                        .unwrap()
                ),
            );
            let lazy = LazyIvfIndex::open(
                Arc::clone(&shared),
                "empty-then-appends",
                7,
                &header,
                &snapshot,
                Some(mutations),
            )
            .await
            .unwrap();
            for query in &queries {
                let expected =
                    signature(visible.search(query, SearchParams::new(35, 1)).unwrap());
                assert_eq!(expected.len(), 32);
                assert!(expected.keys().all(|(id, _, _)| *id != key(101)));
                assert!(!expected.contains_key(&(key(100), 1, FIRST_BIRTH)));
                assert!(expected.contains_key(&(key(100), 2, LAST_BIRTH)));
                assert_eq!(signature(lazy.search(query, 35, 1, 1).unwrap()), expected);
            }
        }
    }
}
