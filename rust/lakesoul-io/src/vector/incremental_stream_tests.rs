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
