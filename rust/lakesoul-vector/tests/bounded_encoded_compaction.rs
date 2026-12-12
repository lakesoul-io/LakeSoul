// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Catalog-free delta-run rewrites with a modelled cut and a concurrent tail.

use std::collections::BTreeMap;
use std::mem::size_of;
use std::sync::Arc;

use futures::StreamExt;
use lakesoul_vector::compaction::{
    EncodedCompactionError, EncodedRunBudget, compact_encoded_run,
};
use lakesoul_vector::rabitq::mutation::MutationState;
use lakesoul_vector::rabitq::segment::{
    ClusterSegmentData, read_segment_full, write_segment,
};
use lakesoul_vector::{
    IdAndVecBatch, IndexHeader, IndexKey, IndexStore, IvfRabitqBuilder, IvfRabitqIndex,
    Metric, RabitqError, RotatorType, SearchParams, SegmentEntry,
};
use object_store::memory::InMemory;
use object_store::path::Path;

const DIM: usize = 33;
const CUT: u64 = 8;
const BUDGET: EncodedRunBudget = EncodedRunBudget {
    max_input_bytes: 1 << 20,
    max_output_bytes: 1 << 20,
    max_rows: 1 << 10,
    max_key_bytes: 1 << 14,
    max_mutation_bytes: 1 << 14,
};

fn key(id: u64) -> IndexKey {
    IndexKey::new(id.to_le_bytes())
}

fn vector(cluster: u32, tag: u64) -> Vec<f32> {
    let center = if cluster == 0 { -20.0 } else { 20.0 };
    (0..DIM)
        .map(|d| center + ((tag * 17 + d as u64 * 13) % 97) as f32 * 0.003)
        .collect()
}

async fn append(
    store: &IndexStore,
    header: &IndexHeader,
    view: &mut Vec<SegmentEntry>,
    cluster: u32,
    ids: impl IntoIterator<Item = u64>,
    birth: u64,
) -> SegmentEntry {
    let ids: Vec<_> = ids.into_iter().collect();
    let mut builder = IvfRabitqBuilder::load(store, header, view).await.unwrap();
    builder
        .insert_batch(IdAndVecBatch {
            ids: ids.iter().copied().map(key).collect(),
            vectors: ids
                .iter()
                .flat_map(|id| vector(cluster, id + birth))
                .collect(),
        })
        .unwrap();
    let (written_header, mut delta) = builder.flush(store).await.unwrap();
    assert_eq!(written_header, *header);
    assert_eq!(delta.len(), 1);
    let mut segment = delta.pop().unwrap();
    assert_eq!(segment.cluster_id, cluster);
    assert_eq!(segment.num_vectors as usize, ids.len());
    segment.birth_version = birth;
    segment.data_files = vec![format!("s3://bucket/data/part-{birth}_0.vortex")];
    view.push(segment.clone());
    segment
}

struct Fixture {
    source: IndexStore,
    header: IndexHeader,
    cut_view: Vec<SegmentEntry>,
    selected: Vec<SegmentEntry>,
    at_cut: MutationState,
}

impl Fixture {
    async fn new(bits: usize, metric: Metric) -> Self {
        let source = IndexStore::new(Arc::new(InMemory::new()), "source".into());
        let index = IvfRabitqIndex::train_with_clusters(
            &[vector(0, 0), vector(1, 1)],
            &[vec![-20.0; DIM], vec![20.0; DIM]],
            &[0, 1],
            bits,
            metric,
            RotatorType::FhtKacRotator,
            42,
            false,
        )
        .unwrap();
        let (mut header, mut cut_view) =
            index.write_base_segments(&source).await.unwrap();
        header.key_kind = 0xa570;
        assert_eq!(header.padded_dim, 64);
        for segment in &mut cut_view {
            segment.birth_version = 1;
        }
        let first = append(&source, &header, &mut cut_view, 1, 100..133, 2).await;
        let moved = append(&source, &header, &mut cut_view, 0, [100], 4).await;
        let last = append(
            &source,
            &header,
            &mut cut_view,
            1,
            [132].into_iter().chain(200..230),
            6,
        )
        .await;
        assert_eq!((first.segment_version, last.segment_version), (1, 2));
        assert_eq!((moved.cluster_id, moved.segment_version), (0, 1));
        let at_cut = MutationState::new(
            CUT,
            4,
            vec![
                (key(100), 4),                    // Upsert moved into an unselected cluster.
                (key(101), 7),                    // Deleted before the cut.
                (key(132), 6),                    // Upsert within the selected run.
                (IndexKey::new([0xfe; 40]), CUT), // Nonselected, spilled mutation key.
            ],
        );
        // Intentionally reversed: the replacement follows segment version order.
        Self {
            source,
            header,
            cut_view,
            selected: vec![last, first],
            at_cut,
        }
    }

    fn stage(&self, name: &str) -> IndexStore {
        IndexStore::new(self.source.store.clone(), format!("source/{name}"))
    }

    fn replace(
        &self,
        current: &[SegmentEntry],
        stage: &str,
        mut replacement: SegmentEntry,
    ) -> Vec<SegmentEntry> {
        replacement.segment_filename =
            format!("{stage}/{}", replacement.segment_filename);
        let mut result: Vec<_> = current
            .iter()
            .filter(|entry| !self.selected.contains(entry))
            .cloned()
            .collect();
        result.push(replacement);
        result.sort_by_key(|entry| (entry.cluster_id, entry.segment_version));
        result
    }

    async fn open(
        &self,
        view: &[SegmentEntry],
        mutation: &MutationState,
    ) -> IvfRabitqIndex {
        IvfRabitqIndex::load_from_segments_with_mutations(
            &self.source,
            &self.header,
            view,
            Some(mutation),
        )
        .await
        .unwrap()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct EncodedRow {
    binary: Vec<u8>,
    extended: Vec<u8>,
    factors: [u32; 7],
}

fn read_row(data: &ClusterSegmentData, row: usize) -> EncodedRow {
    // Independently extract the lane from its shuffled FastScan nibble pair.
    const BATCH: usize = 32;
    let lane = row % BATCH;
    let lane_in_half = lane % 16;
    let pair = (lane_in_half % 8) * 2 + lane_in_half / 8;
    let shift = 4 * (lane / 16);
    let code_bytes = data.padded_dim * BATCH / 8;
    let batch_start = row / BATCH * (code_bytes + BATCH * 3 * 4);
    let binary = (0..data.padded_dim / 8)
        .map(|column| {
            let offset = batch_start + column * BATCH + pair;
            let hi = (data.batch_data[offset] >> shift) & 0xf;
            let lo = (data.batch_data[offset + 16] >> shift) & 0xf;
            (hi << 4) | lo
        })
        .collect();
    let factor = |field: usize| {
        let offset = batch_start + code_bytes + (field * BATCH + lane) * 4;
        u32::from_ne_bytes(data.batch_data[offset..offset + 4].try_into().unwrap())
    };
    EncodedRow {
        binary,
        extended: data.ex_codes_packed[row].to_vec(),
        factors: [
            factor(0),
            factor(1),
            factor(2),
            data.f_add_ex[row].to_bits(),
            data.f_rescale_ex[row].to_bits(),
            data.delta[row].to_bits(),
            data.vl[row].to_bits(),
        ],
    }
}

fn search_scores(index: &IvfRabitqIndex, query: &[f32]) -> BTreeMap<IndexKey, u32> {
    let mut scores = BTreeMap::new();
    for hit in index
        .search(
            query,
            SearchParams::new(index.len() + 1, index.cluster_count()),
        )
        .unwrap()
    {
        assert!(
            scores.insert(hit.id, hit.score.to_bits()).is_none(),
            "duplicate live key"
        );
    }
    assert_eq!(scores.len(), index.live_len());
    scores
}

#[tokio::test]
async fn bounded_run_preserves_codes_and_cut_visibility_with_a_concurrent_tail() {
    for bits in [1, 3, 7] {
        for metric in [Metric::L2, Metric::InnerProduct] {
            let fixture = Fixture::new(bits, metric).await;
            let stage = fixture.stage("run");
            let result = compact_encoded_run(
                &fixture.source,
                &stage,
                &fixture.header,
                &fixture.selected,
                &fixture.at_cut,
                CUT,
                BUDGET,
            )
            .await
            .unwrap();
            assert_eq!(result.header, fixture.header);
            assert_eq!(result.segments.len(), 1);
            let replacement = &result.segments[0];
            assert_eq!(
                (
                    replacement.cluster_id,
                    replacement.segment_version,
                    replacement.birth_version
                ),
                (1, 2, CUT)
            );
            assert_eq!(result.stats.physical_before, 64);
            assert_eq!(result.stats.live_after, 61);
            assert_eq!(result.stats.segments_before, 2);
            assert_eq!(result.stats.segments_after, 1);
            assert_eq!(
                result.stats.bytes_before,
                fixture
                    .selected
                    .iter()
                    .map(|entry| entry.file_size)
                    .sum::<u64>()
            );
            assert_eq!(result.stats.bytes_after, replacement.file_size);
            assert!(result.stats.bytes_after < result.stats.bytes_before);
            assert_eq!(
                replacement.data_files,
                [
                    "s3://bucket/data/part-2_0.vortex",
                    "s3://bucket/data/part-6_0.vortex",
                ]
                .map(str::to_owned)
            );

            let packed = read_segment_full(&stage, &replacement.segment_filename)
                .await
                .unwrap();
            assert_eq!(
                (packed.cluster_id, packed.version, packed.ids.len()),
                (1, 2, 61)
            );
            let mut expected = Vec::new();
            for entry in fixture.selected.iter().rev() {
                let data = read_segment_full(&fixture.source, &entry.segment_filename)
                    .await
                    .unwrap();
                assert_eq!(packed.centroid, data.centroid);
                for (row, id) in data.ids.iter().enumerate() {
                    if fixture.at_cut.is_valid(id, entry.birth_version) {
                        expected.push((id.clone(), read_row(&data, row)));
                    }
                }
            }
            let actual: Vec<_> = packed
                .ids
                .iter()
                .enumerate()
                .map(|(row, id)| (id.clone(), read_row(&packed, row)))
                .collect();
            assert_eq!(actual, expected, "bits={bits}, metric={metric:?}");
            assert!(!packed.ids.contains(&key(100))); // Latest mutation is outside the run.
            assert!(!packed.ids.contains(&key(101)));
            assert_eq!(packed.ids.iter().filter(|id| **id == key(132)).count(), 1);

            let at_cut_before = fixture.open(&fixture.cut_view, &fixture.at_cut).await;
            let cut_replaced =
                fixture.replace(&fixture.cut_view, "run", replacement.clone());
            let at_cut_after = fixture.open(&cut_replaced, &fixture.at_cut).await;

            // Model writes that land while the old-codes replacement is staged.
            let mut current = fixture.cut_view.clone();
            let moved =
                append(&fixture.source, &fixture.header, &mut current, 0, [102], 9).await;
            let tail = append(
                &fixture.source,
                &fixture.header,
                &mut current,
                1,
                [101, 250],
                10,
            )
            .await;
            assert_eq!(tail.segment_version, 3);
            let mut at_current = fixture.at_cut.clone();
            at_current.apply_delta(9, &[key(102)]);
            at_current.apply_delta(10, &[key(101), key(250)]);
            at_current.apply_delta(11, &[key(103)]);
            let before = fixture.open(&current, &at_current).await;
            let replaced = fixture.replace(&current, "run", replacement.clone());
            assert!(replaced.contains(&moved) && replaced.contains(&tail));
            let after = fixture.open(&replaced, &at_current).await;
            for query in [vector(0, 100), vector(1, 102), vector(1, 200)] {
                assert_eq!(
                    search_scores(&at_cut_before, &query),
                    search_scores(&at_cut_after, &query)
                );
                assert_eq!(
                    search_scores(&before, &query),
                    search_scores(&after, &query)
                );
            }
            let hits = after
                .search(&vector(1, 101), SearchParams::new(after.len() + 1, 2))
                .unwrap();
            let birth = |id| {
                hits.iter()
                    .find(|hit| hit.id == key(id))
                    .map(|hit| hit.birth_version)
            };
            assert_eq!(birth(100), Some(4)); // Cut used complete shard state.
            assert_eq!(birth(101), Some(10)); // Reinsertion survives; pruned copy stays gone.
            assert_eq!(birth(102), Some(9)); // Late upsert shadows the promoted copy.
            assert_eq!(birth(103), None); // Late delete shadows the promoted copy.
            assert_eq!(birth(132), Some(CUT));
        }
    }
}

#[tokio::test]
async fn all_dead_run_keeps_empty_terminal_delta_and_unknown_coverage() {
    let fixture = Fixture::new(3, Metric::L2).await;
    let mut selected = fixture.selected.clone();
    selected[0].data_files.clear();
    let all = (100..133).chain(200..230).map(key).collect::<Vec<_>>();
    let mut deleted = fixture.at_cut.clone();
    deleted.apply_delta(CUT, &all);
    let stage = fixture.stage("empty");
    let result = compact_encoded_run(
        &fixture.source,
        &stage,
        &fixture.header,
        &selected,
        &deleted,
        CUT,
        BUDGET,
    )
    .await
    .unwrap();
    assert_eq!(result.stats.live_after, 0);
    let empty = result.segments.into_iter().next().unwrap();
    assert!(empty.data_files.is_empty());
    assert_eq!(
        (
            empty.cluster_id,
            empty.segment_version,
            empty.birth_version,
            empty.num_vectors
        ),
        (1, 2, CUT, 0)
    );
    let data = read_segment_full(&stage, &empty.segment_filename)
        .await
        .unwrap();
    assert!(data.ids.is_empty() && data.batch_data.is_empty());
    assert_eq!(data.version, 2);
    let mut reopened = fixture.replace(&fixture.cut_view, "empty", empty);
    assert_eq!(fixture.open(&reopened, &deleted).await.live_len(), 2);
    let new = append(
        &fixture.source,
        &fixture.header,
        &mut reopened,
        1,
        [1000],
        CUT + 1,
    )
    .await;
    assert_eq!(
        new.segment_version, 3,
        "empty endpoint reserves the terminal version"
    );
    assert_eq!(fixture.open(&reopened, &deleted).await.live_len(), 3);
}

#[tokio::test]
async fn bounded_run_checks_all_budgets_before_any_output_upload() {
    let fixture = Fixture::new(7, Metric::L2).await;
    let measured = compact_encoded_run(
        &fixture.source,
        &fixture.stage("reference"),
        &fixture.header,
        &fixture.selected,
        &fixture.at_cut,
        CUT,
        BUDGET,
    )
    .await
    .unwrap();
    let exact = EncodedRunBudget {
        max_input_bytes: measured.stats.bytes_before,
        max_output_bytes: measured.stats.bytes_after,
        max_rows: measured.stats.physical_before,
        max_key_bytes: 64 * size_of::<u64>(),
        max_mutation_bytes: fixture
            .at_cut
            .entries()
            .iter()
            .map(|(id, _)| size_of::<(IndexKey, u64)>() + id.heap_bytes())
            .sum(),
    };
    let result = compact_encoded_run(
        &fixture.source,
        &fixture.stage("exact"),
        &fixture.header,
        &fixture.selected,
        &fixture.at_cut,
        CUT,
        exact,
    )
    .await
    .unwrap();
    assert_eq!(result.stats, measured.stats);

    let rejected = fixture.stage("rejected");
    for (expected, budget) in [
        (
            "input bytes",
            EncodedRunBudget {
                max_input_bytes: exact.max_input_bytes - 1,
                ..exact
            },
        ),
        (
            "output bytes",
            EncodedRunBudget {
                max_output_bytes: exact.max_output_bytes - 1,
                ..exact
            },
        ),
        (
            "input rows",
            EncodedRunBudget {
                max_rows: exact.max_rows - 1,
                ..exact
            },
        ),
        (
            "input key bytes",
            EncodedRunBudget {
                max_key_bytes: exact.max_key_bytes - 1,
                ..exact
            },
        ),
        (
            "mutation bytes",
            EncodedRunBudget {
                max_mutation_bytes: exact.max_mutation_bytes - 1,
                ..exact
            },
        ),
    ] {
        let error = compact_encoded_run(
            &fixture.source,
            &rejected,
            &fixture.header,
            &fixture.selected,
            &fixture.at_cut,
            CUT,
            budget,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, EncodedCompactionError::BudgetExceeded { resource, required, limit } if resource == expected && required > limit),
            "{error}"
        );
    }
    let rejected_path = Path::from(rejected.prefix());
    assert!(
        rejected
            .store
            .list(Some(&rejected_path))
            .next()
            .await
            .is_none()
    );
}

#[tokio::test]
async fn bounded_run_rejects_bad_identities_future_state_and_live_duplicates() {
    let fixture = Fixture::new(1, Metric::L2).await;
    let output = fixture.stage("invalid");
    let mut wrong_centroid =
        read_segment_full(&fixture.source, &fixture.selected[0].segment_filename)
            .await
            .unwrap();
    wrong_centroid.centroid[0] += 1.0;
    let version = wrong_centroid.version;
    let bad_filename = "inconsistent-centroid.seg";
    write_segment(&fixture.source, bad_filename, &wrong_centroid, version)
        .await
        .unwrap();
    let mut malformed = vec![("too few", fixture.selected[..1].to_vec())];
    for (name, alter) in [
        (
            "mixed clusters",
            (|entries: &mut [SegmentEntry]| entries[0].cluster_id = 0)
                as fn(&mut [SegmentEntry]),
        ),
        ("base", |entries| entries[0].segment_version = 0),
        ("duplicate version", |entries| {
            entries[0].segment_version = entries[1].segment_version
        }),
        ("duplicate filename", |entries| {
            entries[0].segment_filename = entries[1].segment_filename.clone()
        }),
        ("future birth", |entries| entries[0].birth_version = CUT + 1),
        ("unknown birth", |entries| entries[0].birth_version = 0),
        ("payload version mismatch", |entries| {
            entries[0].segment_version += 1
        }),
        ("payload size mismatch", |entries| entries[0].file_size += 1),
        ("invalid path", |entries| {
            entries[0].segment_filename = "../invalid.seg".into()
        }),
        ("inconsistent centroid", |entries| {
            entries[0].segment_filename = "inconsistent-centroid.seg".into()
        }),
    ] {
        let mut entries = fixture.selected.clone();
        alter(&mut entries);
        malformed.push((name, entries));
    }
    for (name, selected) in malformed {
        let error = compact_encoded_run(
            &fixture.source,
            &output,
            &fixture.header,
            &selected,
            &fixture.at_cut,
            CUT,
            BUDGET,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                error,
                EncodedCompactionError::Index(RabitqError::InvalidPersistence(_))
            ),
            "{name}: {error}"
        );
    }
    let future_stamp = MutationState::new(CUT + 1, 0, vec![]);
    let future_entry = MutationState::new(CUT, 1, vec![(key(0), CUT + 1)]);
    for mutation in [&future_stamp, &future_entry] {
        let error = compact_encoded_run(
            &fixture.source,
            &output,
            &fixture.header,
            &fixture.selected,
            mutation,
            CUT,
            BUDGET,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                error,
                EncodedCompactionError::Index(RabitqError::InvalidPersistence(_))
            ),
            "{error}"
        );
    }
    let mut invalid_header = fixture.header.clone();
    invalid_header.ex_bits = 7;
    let error = compact_encoded_run(
        &fixture.source,
        &output,
        &invalid_header,
        &fixture.selected,
        &fixture.at_cut,
        CUT,
        BUDGET,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error,
        EncodedCompactionError::Index(RabitqError::InvalidPersistence(_))
    ));

    // With no cut mutation for 132, both selected copies appear live.
    let ambiguous = MutationState::new(CUT, 0, vec![]);
    let error = compact_encoded_run(
        &fixture.source,
        &output,
        &fixture.header,
        &fixture.selected,
        &ambiguous,
        CUT,
        BUDGET,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, EncodedCompactionError::AmbiguousLiveKey));
    let invalid_path = Path::from(output.prefix());
    assert!(
        output
            .store
            .list(Some(&invalid_path))
            .next()
            .await
            .is_none()
    );
}
