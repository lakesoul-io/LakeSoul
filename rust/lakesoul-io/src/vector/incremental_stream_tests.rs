// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Contract tests for the opt-in incremental suffix stream.  This is a child
//! module of `vector::builder`, so it can exercise both the previous
//! materialising path and the private streaming implementation without exposing
//! an additional production API.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{
    FixedSizeListArray, Float32Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Schema};
use lakesoul_common::IndexKind;
use lakesoul_vector::rabitq::segment::{
    ClusterSegmentData, IndexHeader, IndexStore, SegmentEntry, read_segment_full,
};
use lakesoul_vector::{IvfRabitqBuilder, Metric, RotatorType, VectorIndexConfig};
use object_store::ObjectStore;
use object_store::memory::InMemory;

use super::{VectorShardIndexBuilder, extract_vector_batch};
use crate::index::commit::ResolvedIndex;
use crate::index::key::{KeyCodec, KeyLayout};

const DIM: usize = 2;
const PK_COLUMNS: [&str; 2] = ["tenant", "id"];

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8, false),
        Field::new("id", DataType::UInt64, false),
        Field::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                DIM as i32,
            ),
            true,
        ),
    ]))
}

fn batch(rows: &[(&str, u64, Option<[f32; DIM]>)]) -> RecordBatch {
    let tenants = Arc::new(StringArray::from(
        rows.iter()
            .map(|(tenant, _, _)| *tenant)
            .collect::<Vec<_>>(),
    ));
    let ids = Arc::new(UInt64Array::from(
        rows.iter().map(|(_, id, _)| *id).collect::<Vec<_>>(),
    ));
    let valid = rows
        .iter()
        .map(|(_, _, value)| value.is_some())
        .collect::<Vec<_>>();
    let flat = rows
        .iter()
        .flat_map(|(_, _, value)| value.unwrap_or([0.0, 0.0]))
        .collect::<Vec<_>>();
    let vectors = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Float32, true)),
        DIM as i32,
        Arc::new(Float32Array::from(flat)),
        Some(NullBuffer::from(valid)),
    ));
    RecordBatch::try_new(schema(), vec![tenants, ids, vectors])
        .expect("valid vector batch")
}

fn cdc_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8, false),
        Field::new("id", DataType::UInt64, false),
        Field::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                DIM as i32,
            ),
            true,
        ),
        Field::new("op", DataType::Utf8, true),
    ]))
}

/// Build a CDC batch: `(tenant, id, vector, cdc op)` rows.
fn cdc_batch(rows: &[(&str, u64, Option<[f32; DIM]>, Option<&str>)]) -> RecordBatch {
    let tenants = Arc::new(StringArray::from(
        rows.iter()
            .map(|(tenant, _, _, _)| *tenant)
            .collect::<Vec<_>>(),
    ));
    let ids = Arc::new(UInt64Array::from(
        rows.iter().map(|(_, id, _, _)| *id).collect::<Vec<_>>(),
    ));
    let valid = rows
        .iter()
        .map(|(_, _, value, _)| value.is_some())
        .collect::<Vec<_>>();
    let flat = rows
        .iter()
        .flat_map(|(_, _, value, _)| value.unwrap_or([0.0, 0.0]))
        .collect::<Vec<_>>();
    let vectors = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Float32, true)),
        DIM as i32,
        Arc::new(Float32Array::from(flat)),
        Some(NullBuffer::from(valid)),
    ));
    let ops = Arc::new(StringArray::from(
        rows.iter().map(|(_, _, _, op)| *op).collect::<Vec<_>>(),
    ));
    RecordBatch::try_new(cdc_schema(), vec![tenants, ids, vectors, ops])
        .expect("valid CDC vector batch")
}

fn codec() -> KeyCodec {
    KeyCodec::new(
        KeyLayout::from_schema(&schema(), &PK_COLUMNS.map(str::to_owned)).unwrap(),
    )
    .unwrap()
}

fn config() -> VectorIndexConfig {
    VectorIndexConfig {
        column_name: "vec".into(),
        dim: DIM,
        nlist: 1,
        sample_per_centroid: 64,

        total_bits: 7,
        metric: Metric::L2,
        rotator_type: RotatorType::FhtKacRotator,
        seed: 42,
        use_faster_config: true,
        rebuild_mode: "none".into(),
        max_delta_ratio: 1.0,
    }
}

fn new_builder(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    output_subprefix: &str,
    file_paths: Vec<String>,
) -> VectorShardIndexBuilder {
    VectorShardIndexBuilder::new(
        store,
        config(),
        file_paths,
        PK_COLUMNS.map(str::to_owned).to_vec(),
        lakesoul_common::misc::SecretMap::new(),
        None,
    )
    .with_index_prefix(prefix.to_owned())
    .with_output_subprefix(output_subprefix.to_owned())
    .expect("valid output namespace")
}

async fn make_base(store: Arc<dyn ObjectStore>, prefix: &str) -> ResolvedIndex {
    let rows = batch(&[("base", 1, Some([0.0, 0.0])), ("base", 2, Some([0.1, 0.2]))]);
    let base_codec = KeyCodec::new(
        KeyLayout::from_schema(rows.schema().as_ref(), &PK_COLUMNS.map(str::to_owned))
            .unwrap(),
    )
    .unwrap();
    let base_rows = extract_vector_batch(&rows, &base_codec, "vec", DIM).unwrap();
    let mut builder = IvfRabitqBuilder::new(
        DIM,
        1,
        7,
        Metric::L2,
        RotatorType::FhtKacRotator,
        42,
        true,
        base_codec.layout().kind_hash(),
    );
    builder.insert_batch(base_rows.clone()).unwrap();
    let pass_two = base_rows;
    let trained = builder
        .build(move || futures::stream::iter(vec![pass_two.clone()]))
        .await
        .expect("build one-cluster base with composite keys");
    let header = trained.index_header();
    let istore = IndexStore::new(store, prefix.to_owned());
    let (_, segments) = trained
        .write_base_segments(&istore)
        .await
        .expect("write base anchor");
    ResolvedIndex {
        kind: IndexKind::Vector,
        index_prefix: prefix.to_owned(),
        commit_id: 1,
        generation: 1,
        version: 1,
        header: header.serialize(),
        segments: serde_json::to_value(segments).unwrap(),
        mutation_head: None,
        mutation_records: 0,
    }
}

async fn signatures(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    entries: &[SegmentEntry],
) -> Vec<ClusterSegmentData> {
    let istore = IndexStore::new(Arc::clone(store), prefix.to_owned());
    let mut result = Vec::new();
    for entry in entries {
        result.push(
            read_segment_full(&istore, &entry.segment_filename)
                .await
                .expect("read emitted delta segment"),
        );
    }
    result.sort_by_key(|segment| (segment.cluster_id, segment.version));
    result
}

fn assert_same_segments(left: &[ClusterSegmentData], right: &[ClusterSegmentData]) {
    assert_eq!(left.len(), right.len());
    for (left, right) in left.iter().zip(right) {
        assert_eq!(left.cluster_id, right.cluster_id);
        assert_eq!(left.version, right.version);
        assert_eq!(left.centroid, right.centroid);
        assert_eq!(left.ids, right.ids);
        assert_eq!(left.batch_data, right.batch_data);
        assert_eq!(left.ex_codes_packed, right.ex_codes_packed);
        assert_eq!(left.f_add_ex, right.f_add_ex);
        assert_eq!(left.f_rescale_ex, right.f_rescale_ex);
        assert_eq!(left.delta, right.delta);
        assert_eq!(left.vl, right.vl);
    }
}

fn assert_same_outcomes(
    left: &super::ShardBuildOutcome,
    right: &super::ShardBuildOutcome,
) {
    assert_eq!(left.header, right.header);
    assert_eq!(left.upserted_keys, right.upserted_keys);
    assert_eq!(left.new_segments.len(), right.new_segments.len());
    for (left, right) in left.new_segments.iter().zip(&right.new_segments) {
        assert_eq!(left.cluster_id, right.cluster_id);
        assert_eq!(left.segment_version, right.segment_version);
        assert_eq!(left.num_vectors, right.num_vectors);
        assert_eq!(left.data_files, right.data_files);
    }
}

async fn object_count(store: &Arc<dyn ObjectStore>) -> usize {
    use futures::TryStreamExt;
    store
        .list(None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list test object store")
        .len()
}

fn key_set(keys: &[lakesoul_vector::IndexKey]) -> HashSet<lakesoul_vector::IndexKey> {
    keys.iter().cloned().collect()
}

fn encoded_key_set(
    segments: &[ClusterSegmentData],
) -> HashSet<lakesoul_vector::IndexKey> {
    segments
        .iter()
        .flat_map(|segment| segment.ids.iter().cloned())
        .collect()
}

async fn write_vortex_file(path: &str, batch: RecordBatch) {
    use crate::config::LakeSoulIOConfigBuilder;
    use crate::file_format::PhysicalFormat;
    use crate::writer::create_writer_with_io_config;

    let config = LakeSoulIOConfigBuilder::new()
        .with_files(vec![path.to_owned()])
        .with_primary_keys(PK_COLUMNS.map(str::to_owned).to_vec())
        .with_schema(batch.schema())
        .with_physical_format(PhysicalFormat::VortexCompact)
        .build();
    let mut writer = create_writer_with_io_config(config)
        .await
        .expect("create Vortex writer");
    writer
        .write_record_batch(batch)
        .await
        .expect("write Vortex batch");
    writer.flush_and_close().await.expect("close Vortex writer");
}

#[tokio::test]
async fn real_vortex_mor_materialized_and_streaming_incremental_builds_match() {
    let temp = tempfile::tempdir().unwrap();
    let files = (0..2)
        .map(|version| {
            temp.path()
                .join(format!("suffix-{version}.vortex"))
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    // Two Vortex files have overlapping composite keys (like successive Native
    // upsert commits); an independent NULL key must still appear in the source
    // mutation list even though it contributes no quantized vector row.
    write_vortex_file(
        &files[0],
        batch(&[
            ("alpha", 1, Some([1.0, 0.0])),
            ("beta", 2, Some([0.0, 1.0])),
        ]),
    )
    .await;
    write_vortex_file(
        &files[1],
        batch(&[
            ("alpha", 1, Some([2.0, 0.0])),
            ("beta", 2, Some([0.0, 2.0])),
            ("null-only", 9, None),
        ]),
    )
    .await;

    let prefix = "index";
    let mat_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let stream_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mat_base = make_base(Arc::clone(&mat_store), prefix).await;
    let stream_base = make_base(Arc::clone(&stream_store), prefix).await;
    let keys = PK_COLUMNS.map(str::to_owned).to_vec();

    let materialized = new_builder(
        Arc::clone(&mat_store),
        prefix,
        "_builds/materialized",
        files.clone(),
    )
    .with_base(mat_base)
    .with_streaming_incremental(false);
    let streamed = new_builder(
        Arc::clone(&stream_store),
        prefix,
        "_builds/streamed",
        files.clone(),
    )
    .with_base(stream_base)
    .with_streaming_incremental(true);
    let materialized_outcome =
        materialized.build().await.expect("materialized MOR build");
    let streamed_outcome = streamed.build().await.expect("streaming MOR build");
    assert_same_outcomes(&materialized_outcome, &streamed_outcome);
    assert_eq!(materialized_outcome.upserted_keys.len(), 3);

    let materialized_segments =
        signatures(&mat_store, prefix, &materialized_outcome.new_segments).await;
    let streamed_segments =
        signatures(&stream_store, prefix, &streamed_outcome.new_segments).await;
    assert_same_segments(&materialized_segments, &streamed_segments);
    let encoded_rows = materialized_segments
        .iter()
        .map(|segment| segment.ids.len())
        .sum::<usize>();
    assert_eq!(
        encoded_rows, 2,
        "the independent NULL source key is a mutation, not an encoded row"
    );

    // Independently observe the production MOR reader's suffix output; this
    // guards the composite-PK/NULL expectations without assuming a synthetic
    // stream can represent Native commit semantics.
    let observer = VectorShardIndexBuilder::new(
        Arc::clone(&mat_store),
        config(),
        files,
        keys,
        lakesoul_common::misc::SecretMap::new(),
        None,
    );
    let (_, batches, source_keys) = observer
        .read_batches()
        .await
        .expect("materialize MOR oracle");
    assert_eq!(source_keys, materialized_outcome.upserted_keys);
    assert_eq!(
        batches.iter().map(|batch| batch.ids.len()).sum::<usize>(),
        2
    );
    let independent_null_key = codec()
        .encode_batch(&batch(&[("null-only", 9, None)]))
        .unwrap()
        .remove(0);
    assert!(source_keys.contains(&independent_null_key));
}

#[tokio::test]
async fn fake_mor_batches_keep_last_non_null_and_collect_separate_null_key() {
    let first = batch(&[
        ("repeat", 1, Some([1.0, 0.0])),
        ("stable", 2, Some([0.0, 1.0])),
    ]);
    let second = batch(&[("repeat", 1, Some([0.0, 3.0])), ("null-only", 3, None)]);
    let prefix = "index";
    let mat_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let stream_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mat_base = make_base(Arc::clone(&mat_store), prefix).await;
    let stream_base = make_base(Arc::clone(&stream_store), prefix).await;
    let codec = codec();
    let repeated = codec.encode_batch(&first).unwrap()[0].clone();
    let null_key = codec.encode_batch(&second).unwrap()[1].clone();

    // This is the previous materialized suffix path: gather batches, collect
    // first-seen source keys independently of nullable vector extraction, then
    // insert each extracted batch into one loaded builder.
    let mut seen = HashSet::new();
    let mut source_keys = Vec::new();
    let mut vectors = Vec::new();
    for input in [&first, &second] {
        for key in codec.encode_batch(input).unwrap() {
            if seen.insert(key.clone()) {
                source_keys.push(key);
            }
        }
        vectors.push(extract_vector_batch(input, &codec, "vec", DIM).unwrap());
    }
    let header = IndexHeader::deserialize(&mat_base.header).unwrap();
    let materialized_builder = new_builder(
        Arc::clone(&mat_store),
        prefix,
        "_builds/materialized",
        Vec::new(),
    );
    let mut expected = materialized_builder
        .build_incremental(mat_base, prefix.to_owned(), header, vectors)
        .await
        .expect("previous materialized incremental implementation");
    // The caller used to replace insert-only keys with all source keys so
    // NULL-vector rows mask older indexed values.
    expected.upserted_keys = source_keys;

    let mut streaming_builder = new_builder(
        Arc::clone(&stream_store),
        prefix,
        "_builds/streamed",
        Vec::new(),
    );
    streaming_builder = streaming_builder.with_base(stream_base.clone());
    let actual = streaming_builder
        .build_incremental_from_stream(
            stream_base,
            prefix.to_owned(),
            futures::stream::iter(vec![Ok(first), Ok(second)]),
        )
        .await
        .expect("streamed fake-MOR suffix");
    assert_eq!(actual.upserted_keys.len(), 3);
    assert_same_outcomes(&expected, &actual);
    let old_decoded = signatures(&mat_store, prefix, &expected.new_segments).await;
    let new_decoded = signatures(&stream_store, prefix, &actual.new_segments).await;
    assert_same_segments(&old_decoded, &new_decoded);
    assert_eq!(
        old_decoded
            .iter()
            .map(|segment| segment.ids.len())
            .sum::<usize>(),
        2
    );
    assert!(actual.upserted_keys.contains(&repeated));
    assert!(actual.upserted_keys.contains(&null_key));
}

#[tokio::test]
async fn empty_and_all_null_streams_do_not_emit_delta_segments() {
    let prefix = "index";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = make_base(Arc::clone(&store), prefix).await;
    let base_header = base.header.clone();
    let before = object_count(&store).await;
    let mut empty_builder =
        new_builder(Arc::clone(&store), prefix, "_builds/empty", Vec::new());
    empty_builder = empty_builder.with_base(base.clone());
    let empty = empty_builder
        .build_incremental_from_stream(
            base.clone(),
            prefix.to_owned(),
            futures::stream::empty::<crate::Result<RecordBatch>>(),
        )
        .await
        .expect("empty MOR stream preserves base");
    assert_eq!(empty.header, base_header);
    assert!(empty.new_segments.is_empty());
    assert!(empty.upserted_keys.is_empty());

    let all_null = batch(&[("null-a", 10, None), ("null-b", 11, None)]);
    let mut null_builder =
        new_builder(Arc::clone(&store), prefix, "_builds/all-null", Vec::new());
    null_builder = null_builder.with_base(base.clone());
    let null = null_builder
        .build_incremental_from_stream(
            base,
            prefix.to_owned(),
            futures::stream::iter(vec![Ok(all_null.clone())]),
        )
        .await
        .expect("all-null MOR stream contributes mutations but no encoded rows");
    assert_eq!(null.header, base_header);
    assert!(null.new_segments.is_empty());
    assert_eq!(null.upserted_keys, codec().encode_batch(&all_null).unwrap());
    assert_eq!(
        object_count(&store).await,
        before,
        "empty and all-null streams write no index objects"
    );
}

#[tokio::test]
async fn late_read_error_does_not_leave_partial_delta_objects() {
    let prefix = "index";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = make_base(Arc::clone(&store), prefix).await;
    let before = object_count(&store).await;
    let good = batch(&[("late", 10, Some([1.0, 2.0]))]);
    let mut builder =
        new_builder(Arc::clone(&store), prefix, "_builds/late-error", Vec::new());
    builder = builder.with_base(base.clone());
    let stream = futures::stream::iter(vec![
        Ok(good),
        Err(rootcause::report!("injected late MOR read failure")),
    ]);
    let result = builder
        .build_incremental_from_stream(base, prefix.to_owned(), stream)
        .await;
    assert!(result.is_err(), "late reader failure must fail the build");
    assert_eq!(
        object_count(&store).await,
        before,
        "segments are written only after a complete stream"
    );
}

#[tokio::test]
async fn key_kind_mismatch_fails_before_writing_any_delta() {
    let prefix = "index";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut base = make_base(Arc::clone(&store), prefix).await;
    let mut header = IndexHeader::deserialize(&base.header).unwrap();
    header.key_kind = header.key_kind.wrapping_add(1);
    base.header = header.serialize();
    let before = object_count(&store).await;
    let input = batch(&[("wrong-layout", 10, Some([1.0, 2.0]))]);
    let mut builder = new_builder(
        Arc::clone(&store),
        prefix,
        "_builds/wrong-key-kind",
        Vec::new(),
    );
    builder = builder.with_base(base.clone());
    let result = builder
        .build_incremental_from_stream(
            base,
            prefix.to_owned(),
            futures::stream::iter(vec![Ok(input)]),
        )
        .await;
    assert!(
        result.is_err(),
        "a changed composite PK layout must be refused"
    );
    assert_eq!(
        object_count(&store).await,
        before,
        "layout mismatch must not persist a delta"
    );
}

#[tokio::test]
async fn cdc_delete_rows_keep_mutations_but_not_vectors_incremental_builds() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp
        .path()
        .join("cdc-suffix.vortex")
        .to_string_lossy()
        .into_owned();
    let delta_rows = cdc_batch(&[
        ("alpha", 1, Some([1.0, 0.0]), Some("delete")),
        ("beta", 2, Some([0.0, 1.0]), Some("insert")),
        ("gamma", 3, None, Some("update")),
        ("delta", 4, Some([2.0, 2.0]), Some("delete")),
    ]);
    write_vortex_file(&file, delta_rows.clone()).await;

    let prefix = "index";
    let mat_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let stream_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mat_base = make_base(Arc::clone(&mat_store), prefix).await;
    let stream_base = make_base(Arc::clone(&stream_store), prefix).await;

    let materialized = new_builder(
        Arc::clone(&mat_store),
        prefix,
        "_builds/materialized",
        vec![file.clone()],
    )
    .with_cdc_column("op", false)
    .with_base(mat_base)
    .with_streaming_incremental(false);
    let streamed = new_builder(
        Arc::clone(&stream_store),
        prefix,
        "_builds/streamed",
        vec![file],
    )
    .with_cdc_column("op", false)
    .with_base(stream_base)
    .with_streaming_incremental(true);
    let materialized_outcome =
        materialized.build().await.expect("materialized CDC delta");
    let streamed_outcome = streamed.build().await.expect("streaming CDC delta");
    assert_same_outcomes(&materialized_outcome, &streamed_outcome);

    let expected_keys = codec().encode_batch(&delta_rows).unwrap();
    assert_eq!(
        key_set(&materialized_outcome.upserted_keys),
        key_set(&expected_keys),
        "every source key, including delete rows and null vectors, is a mutation"
    );
    assert_eq!(
        key_set(&streamed_outcome.upserted_keys),
        key_set(&expected_keys)
    );

    let materialized_segments =
        signatures(&mat_store, prefix, &materialized_outcome.new_segments).await;
    let streamed_segments =
        signatures(&stream_store, prefix, &streamed_outcome.new_segments).await;
    assert_same_segments(&materialized_segments, &streamed_segments);
    // Rows 0 and 3 are delete tombstones that still carry non-null vectors,
    // row 2 is a non-delete row with a NULL vector: only row 1 is encoded.
    assert_eq!(
        encoded_key_set(&materialized_segments),
        HashSet::from([expected_keys[1].clone()]),
        "CDC delete rows and null vectors must not contribute encoded vectors"
    );
}

#[tokio::test]
async fn cdc_delete_only_delta_returns_mutation_only_outcome() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp
        .path()
        .join("cdc-delete-only.vortex")
        .to_string_lossy()
        .into_owned();
    let delete_rows = cdc_batch(&[
        ("base", 1, Some([9.0, 9.0]), Some("delete")),
        ("base", 2, Some([8.0, 8.0]), Some("delete")),
    ]);
    write_vortex_file(&file, delete_rows.clone()).await;

    let prefix = "index";
    let expected_keys = codec().encode_batch(&delete_rows).unwrap();

    for (streaming, subprefix) in [
        (false, "_builds/delete-only-materialized"),
        (true, "_builds/delete-only-streamed"),
    ] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut base = make_base(Arc::clone(&store), prefix).await;
        // Production base headers carry a selector path; the delta outcome must
        // preserve it byte-for-byte, including mutation-only deltas.
        let mut header = IndexHeader::deserialize(&base.header).unwrap();
        header.selector_path = Some("selector-missing.bin".to_owned());
        base.header = header.serialize();
        let base_header = base.header.clone();
        let before = object_count(&store).await;
        let outcome =
            new_builder(Arc::clone(&store), prefix, subprefix, vec![file.clone()])
                .with_cdc_column("op", false)
                .with_base(base)
                .with_streaming_incremental(streaming)
                .build()
                .await
                .expect("delete-only CDC delta");
        assert_eq!(
            outcome.header, base_header,
            "a mutation-only delta preserves the base header"
        );
        assert!(
            outcome.new_segments.is_empty(),
            "a mutation-only delta writes no segment"
        );
        assert_eq!(
            key_set(&outcome.upserted_keys),
            key_set(&expected_keys),
            "delete keys must still mask older indexed copies"
        );
        assert_eq!(outcome.upserted_keys.len(), 2);
        assert_eq!(
            object_count(&store).await,
            before,
            "a mutation-only delta writes no index object"
        );
    }
}

#[tokio::test]
async fn cdc_fresh_and_rebuild_exclude_delete_rows() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp
        .path()
        .join("cdc-fresh.vortex")
        .to_string_lossy()
        .into_owned();
    let rows = cdc_batch(&[
        ("alpha", 1, Some([1.0, 0.0]), Some("insert")),
        ("beta", 2, Some([0.0, 1.0]), Some("delete")),
        ("gamma", 3, Some([2.0, 2.0]), Some("insert")),
    ]);
    write_vortex_file(&file, rows.clone()).await;
    let all_keys = codec().encode_batch(&rows).unwrap();
    let visible_keys: HashSet<_> = [all_keys[0].clone(), all_keys[2].clone()]
        .into_iter()
        .collect();

    // `true`: the native reader drops `delete` tombstones after the merge.
    // `false`: the builder's keep-mask drops them in both fresh streaming
    // passes while reading without the native CDC filter.
    for (prefix, filter_deletes) in [("index-native", true), ("index-helper", false)] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let outcome = new_builder(
            Arc::clone(&store),
            prefix,
            "_builds/fresh",
            vec![file.clone()],
        )
        .with_cdc_column("op", filter_deletes)
        .rebuild()
        .await
        .expect("fresh CDC rebuild");
        let segments = signatures(&store, prefix, &outcome.new_segments).await;
        assert_eq!(
            encoded_key_set(&segments),
            visible_keys,
            "delete row must not become a vector anchor (filter_deletes={filter_deletes})"
        );
        assert!(outcome.upserted_keys.is_empty());
    }
}

#[tokio::test]
async fn cdc_reader_projection_appends_change_column_last_and_dedups() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp
        .path()
        .join("cdc-projection.vortex")
        .to_string_lossy()
        .into_owned();
    let rows = cdc_batch(&[
        ("alpha", 1, Some([1.0, 0.0]), Some("insert")),
        ("beta", 2, Some([0.0, 1.0]), Some("delete")),
        ("gamma", 3, Some([2.0, 2.0]), Some("insert")),
    ]);
    write_vortex_file(&file, rows).await;
    let files = vec![file];
    let pks = PK_COLUMNS.map(str::to_owned).to_vec();
    let options = std::collections::HashMap::new();

    let batches = crate::index::reader::read_shard_batches_with_cdc(
        &files,
        &pks,
        &["vec".to_string()],
        &options,
        None,
        Some("op".to_string()),
        false,
    )
    .await
    .expect("CDC reader includes the change column");
    let schema = batches[0].schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, vec!["tenant", "id", "vec", "op"]);
    assert_eq!(
        batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        3,
        "delta reads keep delete tombstones visible"
    );

    let native = crate::index::reader::read_shard_batches_with_cdc(
        &files,
        &pks,
        &["vec".to_string()],
        &options,
        None,
        Some("op".to_string()),
        true,
    )
    .await
    .expect("native CDC filter");
    let schema = native[0].schema();
    assert_eq!(
        schema.field_with_name("op").unwrap().data_type(),
        &DataType::Utf8
    );
    assert_eq!(
        native.iter().map(|b| b.num_rows()).sum::<usize>(),
        2,
        "native CDC filtering drops the delete tombstone"
    );

    let already_projected = crate::index::reader::read_shard_batches_with_cdc(
        &files,
        &pks,
        &["vec".to_string(), "op".to_string()],
        &options,
        None,
        Some("op".to_string()),
        false,
    )
    .await
    .expect("an explicitly projected CDC column is not duplicated");
    let names: Vec<String> = already_projected[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, vec!["tenant", "id", "vec", "op"]);

    let cdc_is_pk = crate::index::reader::read_shard_batches_with_cdc(
        &files,
        &pks,
        &["vec".to_string()],
        &options,
        None,
        Some("tenant".to_string()),
        false,
    )
    .await
    .expect("a CDC column that is already a PK is not duplicated");
    let names: Vec<String> = cdc_is_pk[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, vec!["tenant", "id", "vec"]);
}

#[tokio::test]
async fn cdc_errors_are_reported_for_missing_and_unsupported_columns() {
    let prefix = "index";
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let base = make_base(Arc::clone(&store), prefix).await;

    let missing = batch(&[("alpha", 1, Some([1.0, 0.0]))]);
    let builder = new_builder(
        Arc::clone(&store),
        prefix,
        "_builds/missing-cdc",
        Vec::new(),
    )
    .with_cdc_column("op", false)
    .with_base(base.clone());
    let error = builder
        .build_incremental_from_stream(
            base.clone(),
            prefix.to_owned(),
            futures::stream::iter(vec![Ok(missing)]),
        )
        .await
        .expect_err("missing CDC column must fail");
    assert!(
        format!("{error}").contains("CDC column 'op' not found"),
        "unexpected missing-column error: {error}"
    );

    let unsupported_schema = Arc::new(Schema::new(vec![
        Field::new("tenant", DataType::Utf8, false),
        Field::new("id", DataType::UInt64, false),
        Field::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                DIM as i32,
            ),
            true,
        ),
        Field::new("op", DataType::Int32, true),
    ]));
    let unsupported = RecordBatch::try_new(
        unsupported_schema,
        vec![
            Arc::new(StringArray::from(vec!["alpha"])) as arrow_array::ArrayRef,
            Arc::new(UInt64Array::from(vec![1u64])) as arrow_array::ArrayRef,
            Arc::new(FixedSizeListArray::new(
                Arc::new(Field::new("item", DataType::Float32, true)),
                DIM as i32,
                Arc::new(Float32Array::from(vec![1.0, 0.0])),
                None,
            )) as arrow_array::ArrayRef,
            Arc::new(arrow_array::Int32Array::from(vec![1])) as arrow_array::ArrayRef,
        ],
    )
    .unwrap();
    let builder = new_builder(
        Arc::clone(&store),
        prefix,
        "_builds/unsupported-cdc",
        Vec::new(),
    )
    .with_cdc_column("op", false)
    .with_base(base.clone());
    let error = builder
        .build_incremental_from_stream(
            base.clone(),
            prefix.to_owned(),
            futures::stream::iter(vec![Ok(unsupported)]),
        )
        .await
        .expect_err("unsupported CDC column type must fail");
    assert!(
        format!("{error}").contains("must be Utf8, LargeUtf8 or Utf8View"),
        "unexpected unsupported-type error: {error}"
    );

    // The real data-file reader validates the column before starting the scan.
    let temp = tempfile::tempdir().unwrap();
    let file = temp
        .path()
        .join("no-cdc.vortex")
        .to_string_lossy()
        .into_owned();
    write_vortex_file(&file, batch(&[("alpha", 1, Some([1.0, 0.0]))])).await;
    let file_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let file_base = make_base(Arc::clone(&file_store), prefix).await;
    let error = new_builder(
        Arc::clone(&file_store),
        prefix,
        "_builds/missing-file-cdc",
        vec![file],
    )
    .with_cdc_column("op", false)
    .with_base(file_base)
    .build()
    .await
    .expect_err("data files without the CDC column must fail");
    assert!(
        format!("{error}").contains("CDC column 'op' not found"),
        "unexpected data-file error: {error}"
    );
}
