// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Full-shard compaction preserves the encoded rows and retains only the
//! logical snapshot selected by global birth revisions.

use std::collections::HashMap;
use std::sync::Arc;

use lakesoul_vector::rabitq::mutation::MutationState;
use lakesoul_vector::rabitq::segment::{
    ClusterSegmentData, read_segment_centroid, read_segment_full,
};
use lakesoul_vector::{
    EncodedCompactionError, IdAndVecBatch, IndexHeader, IndexKey, IndexStore,
    IvfRabitqBuilder, IvfRabitqIndex, Metric, RotatorType, SearchParams, SegmentEntry,
    compact_encoded_snapshot,
};
use object_store::ObjectStore;
use object_store::memory::InMemory;

const DIM: usize = 33;
const BATCH: usize = 32;
const PERM: [usize; 16] = [0, 8, 1, 9, 2, 10, 3, 11, 4, 12, 5, 13, 6, 14, 7, 15];
const BOUNDARY_COUNTS: [usize; 7] = [0, 1, 31, 32, 33, 63, 64];

fn key(value: u64) -> IndexKey {
    IndexKey::new(value.to_le_bytes())
}

fn boundary_vector(cluster: usize, offset: usize) -> Vec<f32> {
    let center = cluster as f32 * 100.0 - 300.0;
    (0..DIM)
        .map(|dimension| center + offset as f32 * 0.001 + dimension as f32 * 0.0001)
        .collect()
}

struct Fixture {
    store: Arc<dyn ObjectStore>,
    source: IndexStore,
    header: IndexHeader,
    segments: Vec<SegmentEntry>,
    rows: Vec<(IndexKey, Vec<f32>)>,
}

async fn boundary_fixture(total_bits: usize, metric: Metric) -> Fixture {
    let centroids: Vec<_> = (0..BOUNDARY_COUNTS.len())
        .map(|cluster| {
            let center = cluster as f32 * 100.0 - 300.0;
            vec![center; DIM]
        })
        .collect();
    let mut data = Vec::new();
    let mut assignments = Vec::new();
    let mut rows = Vec::new();
    for (cluster, count) in BOUNDARY_COUNTS.iter().copied().enumerate() {
        for offset in 0..count {
            let id = key(data.len() as u64);
            let vector = boundary_vector(cluster, offset);
            data.push(vector.clone());
            assignments.push(cluster);
            rows.push((id, vector));
        }
    }
    let index = IvfRabitqIndex::train_with_clusters(
        &data,
        &centroids,
        &assignments,
        total_bits,
        metric,
        RotatorType::FhtKacRotator,
        42,
        false,
    )
    .unwrap();

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = IndexStore::new(store.clone(), "source".to_owned());
    let (header, mut segments) = index.write_base_segments(&source).await.unwrap();
    for segment in &mut segments {
        segment.birth_version = 1;
        segment.data_files = vec![format!("source-{}.vortex", segment.cluster_id)];
    }
    Fixture {
        store,
        source,
        header,
        segments,
        rows,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct EncodedRow {
    cluster_id: u32,
    binary_code: Vec<u8>,
    ex_code: Vec<u8>,
    factors: [u32; 7],
}

fn encoded_row(data: &ClusterSegmentData, row: usize) -> EncodedRow {
    let padded_dim = data.padded_dim;
    let dim_bytes = padded_dim / 8;
    let batch = row / BATCH;
    let lane = row % BATCH;
    let stride = padded_dim * BATCH / 8 + BATCH * 3 * std::mem::size_of::<f32>();
    let binary_bytes = padded_dim * BATCH / 8;
    let batch_offset = batch * stride;
    let mut binary_code = vec![0u8; padded_dim];

    for column in 0..dim_bytes {
        let offset = batch_offset + column * BATCH;
        let mut upper = [0u8; BATCH];
        let mut lower = [0u8; BATCH];
        for index in 0..16 {
            let upper_pair = data.batch_data[offset + index];
            let lower_pair = data.batch_data[offset + index + 16];
            upper[PERM[index]] = upper_pair & 15;
            upper[PERM[index] + 16] = upper_pair >> 4;
            lower[PERM[index]] = lower_pair & 15;
            lower[PERM[index] + 16] = lower_pair >> 4;
        }
        let byte = (upper[lane] << 4) | lower[lane];
        for bit in 0..8 {
            binary_code[column * 8 + bit] = (byte >> (7 - bit)) & 1;
        }
    }

    let read_factor = |field: usize| {
        let offset = batch_offset + binary_bytes + (field * BATCH + lane) * 4;
        f32::from_ne_bytes(data.batch_data[offset..offset + 4].try_into().unwrap())
            .to_bits()
    };
    EncodedRow {
        cluster_id: data.cluster_id,
        binary_code,
        ex_code: data.ex_codes_packed[row].to_vec(),
        factors: [
            read_factor(0),
            read_factor(1),
            read_factor(2),
            data.f_add_ex[row].to_bits(),
            data.f_rescale_ex[row].to_bits(),
            data.delta[row].to_bits(),
            data.vl[row].to_bits(),
        ],
    }
}

async fn encoded_rows(
    store: &IndexStore,
    segments: &[SegmentEntry],
    mutation: Option<&MutationState>,
) -> HashMap<IndexKey, EncodedRow> {
    let mut rows = HashMap::new();
    for entry in segments {
        let mut data = read_segment_full(store, &entry.segment_filename)
            .await
            .unwrap();
        data.birth_version = entry.birth_version;
        for row in 0..data.ids.len() {
            let id = &data.ids[row];
            if !mutation.is_none_or(|state| state.is_valid(id, data.birth_version)) {
                continue;
            }
            assert!(rows.insert(id.clone(), encoded_row(&data, row)).is_none());
        }
    }
    rows
}

fn published(mut segments: Vec<SegmentEntry>, birth: u64) -> Vec<SegmentEntry> {
    for segment in &mut segments {
        segment.birth_version = birth;
    }
    segments
}

#[tokio::test]
async fn compaction_preserves_packed_rows_for_bit_widths_metrics_and_batch_edges() {
    for total_bits in [1, 3, 7] {
        for metric in [Metric::L2, Metric::InnerProduct] {
            let fixture = boundary_fixture(total_bits, metric).await;
            let output = IndexStore::new(fixture.store.clone(), "output".to_owned());
            let original = IvfRabitqIndex::load_from_segments_with_mutations(
                &fixture.source,
                &fixture.header,
                &fixture.segments,
                None,
            )
            .await
            .unwrap();
            let before_codes =
                encoded_rows(&fixture.source, &fixture.segments, None).await;
            assert_eq!(before_codes.len(), BOUNDARY_COUNTS.iter().sum::<usize>());

            let result = compact_encoded_snapshot(
                &fixture.source,
                &output,
                &fixture.header,
                &fixture.segments,
                None,
            )
            .await
            .unwrap();
            assert_eq!(result.header, fixture.header);
            assert_eq!(result.stats.physical_before, fixture.rows.len());
            assert_eq!(result.stats.live_after, fixture.rows.len());
            assert_eq!(result.stats.segments_before, BOUNDARY_COUNTS.len());
            assert_eq!(result.stats.segments_after, BOUNDARY_COUNTS.len());
            assert!(result.stats.bytes_after > 0);
            assert!(result.stats.bytes_before > 0);

            let expected_coverage: Vec<_> = (0..BOUNDARY_COUNTS.len())
                .map(|cluster| format!("source-{cluster}.vortex"))
                .collect();
            assert!(result.segments.iter().all(|segment| {
                segment.segment_version == 0
                    && segment.birth_version == 0
                    && segment.data_files == expected_coverage
            }));
            assert_eq!(
                result
                    .segments
                    .iter()
                    .map(|segment| segment.num_vectors as usize)
                    .collect::<Vec<_>>(),
                BOUNDARY_COUNTS.to_vec()
            );

            // Simulate the caller stamping the generation revision after CAS.
            let output_segments = published(result.segments.clone(), 1);
            let compacted = IvfRabitqIndex::load_from_segments_with_mutations(
                &output,
                &result.header,
                &output_segments,
                None,
            )
            .await
            .unwrap();
            assert_eq!(compacted.index_header(), original.index_header());
            assert_eq!(compacted.len(), original.len());
            assert_eq!(compacted.live_len(), original.live_len());
            assert_eq!(
                encoded_rows(&output, &output_segments, None).await,
                before_codes,
                "bits={total_bits}, metric={metric:?}"
            );
            for (id, _) in &fixture.rows {
                assert_eq!(
                    compacted.fetch_embedding(id),
                    original.fetch_embedding(id),
                    "reconstruction changed for key {id:?}"
                );
            }
            for (_, query) in fixture.rows.iter().step_by(17) {
                assert_eq!(
                    compacted
                        .search(
                            query,
                            SearchParams::new(
                                original.len() + 1,
                                original.cluster_count()
                            ),
                        )
                        .unwrap(),
                    original
                        .search(
                            query,
                            SearchParams::new(
                                original.len() + 1,
                                original.cluster_count()
                            ),
                        )
                        .unwrap(),
                    "scores changed for bits={total_bits}, metric={metric:?}"
                );
            }

            if total_bits == 1 && metric == Metric::L2 {
                let mut unknown_coverage = fixture.segments.clone();
                unknown_coverage[0].data_files.clear();
                let unknown_output =
                    IndexStore::new(fixture.store.clone(), "unknown-coverage".to_owned());
                let unknown_result = compact_encoded_snapshot(
                    &fixture.source,
                    &unknown_output,
                    &fixture.header,
                    &unknown_coverage,
                    None,
                )
                .await
                .unwrap();
                assert!(
                    unknown_result
                        .segments
                        .iter()
                        .all(|segment| segment.data_files.is_empty())
                );
            }
        }
    }
}

#[tokio::test]
async fn compaction_applies_global_mutations_and_rejects_ambiguous_live_duplicates() {
    let centroids = [vec![-20.0; DIM], vec![20.0; DIM]];
    let data = [vec![-20.1; DIM], vec![-19.9; DIM], vec![19.9; DIM]];
    let assignments = [0, 0, 1];
    let index = IvfRabitqIndex::train_with_clusters(
        &data,
        &centroids,
        &assignments,
        7,
        Metric::L2,
        RotatorType::FhtKacRotator,
        7,
        false,
    )
    .unwrap();
    let shared: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = IndexStore::new(shared.clone(), "upsert-source".to_owned());
    let (header, mut segments) = index.write_base_segments(&source).await.unwrap();
    for segment in &mut segments {
        segment.birth_version = 1;
        segment.data_files = vec!["base.vortex".to_owned()];
    }

    let newest = vec![20.1; DIM];
    let mut builder = IvfRabitqBuilder::load(&source, &header, &segments)
        .await
        .unwrap();
    builder
        .insert_batch(IdAndVecBatch {
            ids: vec![key(1)],
            vectors: newest.clone(),
        })
        .unwrap();
    let (_, mut delta, upserted) = builder.flush_with_mutations(&source).await.unwrap();
    assert_eq!(upserted, vec![key(1)]);
    for segment in &mut delta {
        segment.birth_version = 2;
    }
    let mut source_snapshot = segments.clone();
    source_snapshot.extend(delta);
    let mutation = MutationState::new(2, 1, vec![(key(1), 2)]);
    let original = IvfRabitqIndex::load_from_segments_with_mutations(
        &source,
        &header,
        &source_snapshot,
        Some(&mutation),
    )
    .await
    .unwrap();
    assert_eq!(original.len(), 4);
    assert_eq!(original.live_len(), 3);

    let output = IndexStore::new(shared.clone(), "upsert-output".to_owned());
    let before_codes = encoded_rows(&source, &source_snapshot, Some(&mutation)).await;
    let result = compact_encoded_snapshot(
        &source,
        &output,
        &header,
        &source_snapshot,
        Some(&mutation),
    )
    .await
    .unwrap();
    assert_eq!(result.stats.physical_before, 4);
    assert_eq!(result.stats.live_after, 3);
    assert_eq!(result.segments.len(), 2);
    assert!(
        result
            .segments
            .iter()
            .all(|segment| segment.data_files.is_empty())
    );
    let output_snapshot = published(result.segments.clone(), 1);
    let compacted = IvfRabitqIndex::load_from_segments_with_mutations(
        &output,
        &header,
        &output_snapshot,
        None,
    )
    .await
    .unwrap();
    assert_eq!(compacted.len(), 3);
    assert_eq!(compacted.live_len(), 3);
    assert_eq!(
        encoded_rows(&output, &output_snapshot, None).await,
        before_codes
    );
    assert_eq!(
        compacted.fetch_embedding(&key(1)),
        original.fetch_embedding(&key(1))
    );
    for query in [&data[0], &newest] {
        let old_hits = original
            .search(query, SearchParams::new(8, original.cluster_count()))
            .unwrap();
        let new_hits = compacted
            .search(query, SearchParams::new(8, compacted.cluster_count()))
            .unwrap();
        assert_eq!(
            old_hits
                .iter()
                .map(|hit| (&hit.id, hit.score.to_bits()))
                .collect::<Vec<_>>(),
            new_hits
                .iter()
                .map(|hit| (&hit.id, hit.score.to_bits()))
                .collect::<Vec<_>>()
        );
    }

    // Historical equal-birth copies are not safe to resolve by cluster order.
    let mut ambiguous_snapshot = source_snapshot;
    for segment in &mut ambiguous_snapshot {
        if segment.segment_version == 0 {
            segment.birth_version = 2;
        }
    }
    let ambiguous_output = IndexStore::new(shared, "ambiguous-output".to_owned());
    let error = compact_encoded_snapshot(
        &source,
        &ambiguous_output,
        &header,
        &ambiguous_snapshot,
        None,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, EncodedCompactionError::AmbiguousLiveKey));
}

#[tokio::test]
async fn all_dead_compaction_keeps_centroid_anchors_for_loaded_insert() {
    let fixture = boundary_fixture(3, Metric::L2).await;
    let mutation = MutationState::new(
        2,
        1,
        fixture.rows.iter().map(|(id, _)| (id.clone(), 2)).collect(),
    );
    let output = IndexStore::new(fixture.store.clone(), "all-dead-output".to_owned());
    let result = compact_encoded_snapshot(
        &fixture.source,
        &output,
        &fixture.header,
        &fixture.segments,
        Some(&mutation),
    )
    .await
    .unwrap();
    assert_eq!(result.stats.physical_before, fixture.rows.len());
    assert_eq!(result.stats.live_after, 0);
    assert_eq!(result.segments.len(), BOUNDARY_COUNTS.len());
    assert!(
        result
            .segments
            .iter()
            .all(|segment| segment.num_vectors == 0)
    );
    for cluster_id in 0..BOUNDARY_COUNTS.len() as u32 {
        let source_anchor = fixture
            .segments
            .iter()
            .find(|segment| {
                segment.cluster_id == cluster_id && segment.segment_version == 0
            })
            .unwrap();
        let output_anchor = result
            .segments
            .iter()
            .find(|segment| segment.cluster_id == cluster_id)
            .unwrap();
        let (_, source_centroid) = read_segment_centroid(
            &fixture.source,
            &source_anchor.segment_filename,
            fixture.header.padded_dim,
        )
        .await
        .unwrap();
        let (_, output_centroid) = read_segment_centroid(
            &output,
            &output_anchor.segment_filename,
            fixture.header.padded_dim,
        )
        .await
        .unwrap();
        assert_eq!(output_centroid, source_centroid);
    }
    let base = published(result.segments.clone(), 1);
    let empty = IvfRabitqIndex::load_from_segments_with_mutations(
        &output,
        &result.header,
        &base,
        None,
    )
    .await
    .unwrap();
    assert_eq!(empty.len(), 0);
    assert_eq!(empty.live_len(), 0);
    assert_eq!(empty.cluster_count(), BOUNDARY_COUNTS.len());

    let mut builder = IvfRabitqBuilder::load(&output, &result.header, &base)
        .await
        .unwrap();
    let appended = boundary_vector(3, 100);
    let reinserted = fixture.rows[0].0.clone();
    builder
        .insert_batch(IdAndVecBatch {
            ids: vec![reinserted.clone()],
            vectors: appended.clone(),
        })
        .unwrap();
    let (_, mut delta) = builder.flush(&output).await.unwrap();
    for segment in &mut delta {
        segment.birth_version = 2;
    }
    assert_eq!(delta.len(), 1);
    let mut with_insert = base;
    with_insert.extend(delta);
    let reopened = IvfRabitqIndex::load_from_segments_with_mutations(
        &output,
        &result.header,
        &with_insert,
        None,
    )
    .await
    .unwrap();
    assert_eq!(reopened.len(), 1);
    assert_eq!(reopened.live_len(), 1);
    assert_eq!(
        reopened
            .search(&appended, SearchParams::new(1, reopened.cluster_count()))
            .unwrap()[0]
            .id,
        reinserted
    );
}
