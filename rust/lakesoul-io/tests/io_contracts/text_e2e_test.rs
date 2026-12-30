// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end: build text index splits from parquet data and search them
//! through `LakeSoulReader` with exact candidate verification.

use std::sync::Arc;

use arrow_array::{ArrayRef, Float32Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::TryStreamExt;
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use lakesoul_io::config::LakeSoulIOConfig;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::reader::LakeSoulReader;
use lakesoul_io::text::builder::{TextBuildOutcome, TextShardIndexBuilder};
use lakesoul_io::text::verify::TEXT_SCORE_FIELD;
use lakesoul_io::writer::create_writer_with_io_config;
use lakesoul_text::TextIndexConfig;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use parquet::arrow::ArrowWriter;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
    ]))
}

fn batch(rows: &[(u64, &str)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _)| *id).collect();
    let texts: Vec<&str> = rows.iter().map(|(_, text)| *text).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(UInt64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(texts)) as ArrayRef,
        ],
    )
    .unwrap()
}

fn cdc_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
    ]))
}

fn cdc_batch(rows: &[(u64, &str, &str)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _, _)| *id).collect();
    let texts: Vec<&str> = rows.iter().map(|(_, text, _)| *text).collect();
    let ops: Vec<&str> = rows.iter().map(|(_, _, op)| *op).collect();
    RecordBatch::try_new(
        cdc_schema(),
        vec![
            Arc::new(UInt64Array::from(ids)) as ArrayRef,
            Arc::new(StringArray::from(texts)) as ArrayRef,
            Arc::new(StringArray::from(ops)) as ArrayRef,
        ],
    )
    .unwrap()
}

async fn write_with_schema(
    prefix: &str,
    schema: SchemaRef,
    batch: &RecordBatch,
) -> Vec<String> {
    let config = LakeSoulIOConfig::builder()
        .with_prefix(prefix.to_string())
        .with_schema(schema)
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_thread_num(1)
        .with_batch_size(8)
        .build();
    let mut writer = create_writer_with_io_config(config).await.unwrap();
    writer.write_record_batch(batch.clone()).await.unwrap();
    writer
        .flush_and_close()
        .await
        .unwrap()
        .into_iter()
        .map(|output| output.file_path)
        .collect()
}

async fn write_cdc(prefix: &str, batch: &RecordBatch) -> Vec<String> {
    write_with_schema(prefix, cdc_schema(), batch).await
}

async fn write(prefix: &str, batch: &RecordBatch) -> Vec<String> {
    let config = LakeSoulIOConfig::builder()
        .with_prefix(prefix.to_string())
        .with_schema(schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_thread_num(1)
        .with_batch_size(8)
        .build();
    let mut writer = create_writer_with_io_config(config).await.unwrap();
    writer.write_record_batch(batch.clone()).await.unwrap();
    writer
        .flush_and_close()
        .await
        .unwrap()
        .into_iter()
        .map(|output| output.file_path)
        .collect()
}

fn config() -> TextIndexConfig {
    TextIndexConfig {
        column_name: "body".to_string(),
        tokenizer: "jieba".to_string(),
        with_positions: true,
        stored: false,
    }
}

async fn build_split(index_prefix: &str, files: Vec<String>) -> ResolvedIndex {
    let outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        files,
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .build()
    .await
    .unwrap();
    assert_eq!(
        outcome.index_prefix.trim_end_matches('/'),
        index_prefix.trim_end_matches('/')
    );
    let segments = outcome.segments_json().unwrap();
    ResolvedIndex {
        kind: IndexKind::Text,
        index_prefix: outcome.index_prefix,
        commit_id: 1,
        generation: 1,
        version: 1,
        header: outcome.header,
        segments,
        mutation_head: None,
        mutation_records: 0,
    }
}

#[tokio::test]
async fn cdc_delta_builder_collects_mutation_keys_and_filters_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let index_prefix = format!("{prefix}/_text_index/body/-5/0");
    let base_files = write_cdc(
        &prefix,
        &cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
            (4, "date cake", "insert"),
        ]),
    )
    .await;
    let base_outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        base_files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_cdc_column("op")
    .build()
    .await
    .unwrap();
    assert_eq!(
        base_outcome.index_prefix.trim_end_matches('/'),
        index_prefix.trim_end_matches('/')
    );
    assert_eq!(base_outcome.new_splits.len(), 1);
    let base_split = &base_outcome.new_splits[0];
    assert!(!base_split.build_id.is_empty());
    assert_eq!(base_split.part_index, 0);
    assert_eq!(base_split.part_count, 1);
    assert_eq!(base_split.key_min, Some(1));
    assert_eq!(base_split.key_max, Some(4));
    assert!(base_split.cdc_visibility_complete);
    assert!(!base_split.cdc_delta);
    assert_eq!(base_split.cdc_change_column.as_deref(), Some("op"));
    assert_eq!(base_split.data_files, base_files);
    assert!(base_outcome.mutation_keys.is_empty());
    let base = ResolvedIndex {
        kind: IndexKind::Text,
        index_prefix: base_outcome.index_prefix.clone(),
        commit_id: 1,
        generation: 1,
        version: 1,
        header: base_outcome.header.clone(),
        segments: base_outcome.segments_json().unwrap(),
        mutation_head: None,
        mutation_records: 0,
    };

    // One raw CDC delta: update an existing key, delete a key, insert a new
    // key and update another key to empty text.  Delete tombstones and empty
    // rows produce no document but every touched key must become a mutation.
    let delta_files = write_cdc(
        &prefix,
        &cdc_batch(&[
            (1, "cherry tart", "update"),
            (2, "banana bread", "delete"),
            (3, "elderberry pie", "insert"),
            (4, "", "update"),
        ]),
    )
    .await;
    let delta_outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        delta_files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_cdc_column("op")
    .with_base(base.clone())
    .build()
    .await
    .unwrap();
    assert_eq!(delta_outcome.mutation_keys, vec![1, 2, 3, 4]);
    assert_eq!(delta_outcome.new_splits.len(), 1);
    let delta_split = &delta_outcome.new_splits[0];
    assert!(!delta_split.build_id.is_empty());
    assert_ne!(delta_split.build_id, base_split.build_id);
    assert_eq!(delta_split.part_index, 0);
    assert_eq!(delta_split.part_count, 1);
    assert_eq!(delta_split.key_min, None);
    assert_eq!(delta_split.key_max, None);
    assert_eq!(
        delta_split.num_docs, 2,
        "only visible non-empty rows are indexed"
    );
    assert!(delta_split.cdc_delta);
    assert!(!delta_split.cdc_visibility_complete);
    assert_eq!(delta_split.cdc_change_column.as_deref(), Some("op"));
    assert_eq!(delta_split.data_files, delta_files);
    assert!(!delta_split.clean_chain);
    assert_eq!(
        delta_split.birth_version, 0,
        "the commit caller stamps the revision"
    );

    // A delete-only delta still publishes an empty coverage split and the
    // tombstone key so the mutation chain can hide the base document.
    let delete_files =
        write_cdc(&prefix, &cdc_batch(&[(3, "elderberry pie", "delete")])).await;
    let delete_outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        delete_files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_cdc_column("op")
    .with_base(base)
    .build()
    .await
    .unwrap();
    assert_eq!(delete_outcome.mutation_keys, vec![3]);
    assert_eq!(delete_outcome.new_splits.len(), 1);
    let empty_split = &delete_outcome.new_splits[0];
    assert_eq!(empty_split.num_docs, 0);
    assert!(!empty_split.build_id.is_empty());
    assert_eq!(empty_split.part_index, 0);
    assert_eq!(empty_split.part_count, 1);
    assert_eq!(empty_split.key_min, None);
    assert_eq!(empty_split.key_max, None);
    assert!(empty_split.cdc_delta);
    assert!(!empty_split.cdc_visibility_complete);
    assert_eq!(empty_split.data_files, delete_files);
}

async fn read_ids(
    prefix: &str,
    files: Vec<String>,
    target_schema: SchemaRef,
    query: &str,
    resolved: Vec<ResolvedIndex>,
) -> Vec<u64> {
    let mut ids = read_ids_top_k(prefix, files, target_schema, query, 10, resolved).await;
    ids.sort_unstable();
    ids
}

/// Read every search hit up to `top_k` in reader order.
async fn read_ids_top_k(
    prefix: &str,
    files: Vec<String>,
    target_schema: SchemaRef,
    query: &str,
    top_k: usize,
    resolved: Vec<ResolvedIndex>,
) -> Vec<u64> {
    let config = LakeSoulIOConfig::builder()
        .with_prefix(prefix.to_string())
        .with_files(files)
        .with_schema(target_schema)
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_thread_num(1)
        .with_batch_size(8)
        .with_option("text_search_column", "body")
        .with_option("text_search_query", query)
        .with_option("text_search_top_k", top_k.to_string())
        .with_resolved_index_shards(resolved)
        .build();
    let mut reader = LakeSoulReader::new(config).unwrap();
    reader.start().await.unwrap();
    let mut ids = vec![];
    while let Some(record) = reader.next_rb().await {
        let record = record.unwrap();
        let values = record
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        for i in 0..record.num_rows() {
            ids.push(values.value(i));
        }
    }
    ids
}

/// Read a text search with `text_search_scores=true` and return the output
/// schema field names plus `(id, score)` rows.
async fn read_scored(
    prefix: &str,
    files: Vec<String>,
    target_schema: SchemaRef,
    query: &str,
    resolved: Vec<ResolvedIndex>,
) -> (Vec<String>, Vec<(u64, f32)>) {
    let config = LakeSoulIOConfig::builder()
        .with_prefix(prefix.to_string())
        .with_files(files)
        .with_schema(target_schema)
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_thread_num(1)
        .with_batch_size(8)
        .with_option("text_search_column", "body")
        .with_option("text_search_query", query)
        .with_option("text_search_top_k", "10")
        .with_option("text_search_scores", "true")
        .with_resolved_index_shards(resolved)
        .build();
    let mut reader = LakeSoulReader::new(config).unwrap();
    reader.start().await.unwrap();
    let mut names = Vec::new();
    let mut rows = Vec::new();
    while let Some(record) = reader.next_rb().await {
        let record = record.unwrap();
        if names.is_empty() {
            names = record
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect();
        }
        let ids = record
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let scores = record
            .column_by_name(TEXT_SCORE_FIELD)
            .unwrap()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        for row in 0..record.num_rows() {
            rows.push((ids.value(row), scores.value(row)));
        }
    }
    rows.sort_by_key(|(id, _)| *id);
    (names, rows)
}

/// Scores are attached to verified rows: stale candidates are dropped and
/// the remaining rows carry their positive BM25 score.  The caller schema
/// may declare the reserved score field up front or let it be appended.
#[tokio::test]
async fn scores_are_exposed_and_stale_candidates_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();

    let inserted = write(
        &prefix,
        &batch(&[
            (1, "apple apple apple"),
            (2, "apple banana banana"),
            (3, "cherry cherry cherry"),
        ]),
    )
    .await;
    let updated = write(&prefix, &batch(&[(2, "date tart")])).await;
    let index_prefix = format!("{prefix}/_text_index/body/-5/0");

    let first = build_split(&index_prefix, inserted.clone()).await;
    let second = build_split(&index_prefix, updated.clone()).await;
    let mut resolved = first.clone();
    let mut segments = first.segments.as_array().cloned().unwrap_or_default();
    segments.extend(second.segments.as_array().cloned().unwrap_or_default());
    resolved.segments = serde_json::Value::Array(segments);
    let all_files: Vec<String> = inserted.iter().chain(updated.iter()).cloned().collect();

    // Caller declares only the primary key: the score column is appended.
    let target = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    let (names, rows) = read_scored(
        &prefix,
        all_files.clone(),
        target,
        "apple",
        vec![resolved.clone()],
    )
    .await;
    assert_eq!(names, vec!["id", TEXT_SCORE_FIELD]);
    assert_eq!(rows.len(), 1, "stale candidate leaked: {rows:?}");
    assert_eq!(rows[0].0, 1);
    assert!(rows[0].1 > 0.0, "score must be positive: {rows:?}");

    // Caller declares the score column up front: it is filled in place and
    // the projected text column is preserved.
    let target = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new(TEXT_SCORE_FIELD, DataType::Float32, true),
    ]));
    let (names, rows) =
        read_scored(&prefix, all_files, target, "cherry", vec![resolved]).await;
    assert_eq!(names, vec!["id", "body", TEXT_SCORE_FIELD]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, 3);
    assert!(rows[0].1 > 0.0);
}

/// Identical documents in different splits must get the same BM25 score:
/// all splits of one shard are scored against one statistics set, not
/// against the local statistics of the split they happen to live in.
#[tokio::test]
async fn multi_split_scores_share_one_bm25_statistics_set() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();

    let first_files = write(
        &prefix,
        &batch(&[
            (1, "apple banana"),
            (2, "apple banana"),
            (3, "apple banana"),
        ]),
    )
    .await;
    let second_files = write(&prefix, &batch(&[(4, "apple banana")])).await;
    let index_prefix = format!("{prefix}/_text_index/body/-5/0");
    let first = build_split(&index_prefix, first_files.clone()).await;
    let second = build_split(&index_prefix, second_files.clone()).await;
    let mut resolved = first.clone();
    let mut segments = first.segments.as_array().cloned().unwrap_or_default();
    segments.extend(second.segments.as_array().cloned().unwrap_or_default());
    resolved.segments = serde_json::Value::Array(segments);

    let all_files: Vec<String> = first_files.into_iter().chain(second_files).collect();
    let target = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    let (_, rows) =
        read_scored(&prefix, all_files, target, "apple", vec![resolved]).await;
    assert_eq!(
        rows.len(),
        4,
        "all matching rows must be returned: {rows:?}"
    );
    let min = rows
        .iter()
        .map(|(_, score)| *score)
        .fold(f32::INFINITY, f32::min);
    let max = rows
        .iter()
        .map(|(_, score)| *score)
        .fold(f32::NEG_INFINITY, f32::max);
    assert!(
        max - min < 1e-6,
        "identical documents in different splits must share BM25 statistics: {rows:?}"
    );
}

/// The split of the inserted data is stale for the updated row: the index
/// candidate must be verified against the current text and dropped.
#[tokio::test]
async fn stale_update_is_not_returned() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();

    let inserted = write(&prefix, &batch(&[(1, "apple pie"), (2, "banana bread")])).await;
    let updated = write(&prefix, &batch(&[(1, "cherry tart")])).await;
    let index_prefix = format!("{prefix}/_text_index/body/-5/0");

    // Two splits: the original insert and the incremental update split.
    let first = build_split(&index_prefix, inserted.clone()).await;
    let second = build_split(&index_prefix, updated.clone()).await;
    let mut resolved = first.clone();
    let mut segments = first.segments.as_array().cloned().unwrap_or_default();
    segments.extend(second.segments.as_array().cloned().unwrap_or_default());
    resolved.segments = serde_json::Value::Array(segments);

    let all_files: Vec<String> = inserted.iter().chain(updated.iter()).cloned().collect();
    let target = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));

    // "apple" only existed in the superseded version of id=1.
    let ids = read_ids(
        &prefix,
        all_files.clone(),
        target.clone(),
        "apple",
        vec![resolved.clone()],
    )
    .await;
    assert!(ids.is_empty(), "stale text matched: {ids:?}");

    // The current text of id=1 and the untouched row are found.
    let ids = read_ids(
        &prefix,
        all_files.clone(),
        target.clone(),
        "cherry",
        vec![resolved.clone()],
    )
    .await;
    assert_eq!(ids, vec![1]);
    let ids = read_ids(
        &prefix,
        all_files.clone(),
        target.clone(),
        "banana",
        vec![resolved],
    )
    .await;
    assert_eq!(ids, vec![2]);
}

/// The text column is read for verification even when the caller does not
/// project it, and it is removed from the output again.
#[tokio::test]
async fn hidden_text_column_is_dropped_and_chinese_matches() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let files = write(
        &prefix,
        &batch(&[(10, "机器学习与向量检索"), (11, "全文检索使用倒排索引")]),
    )
    .await;
    let index_prefix = format!("{prefix}/_text_index/body/-5/0");
    let resolved = build_split(&index_prefix, files.clone()).await;

    // The caller only asks for the primary key: verification still needs the
    // text column internally.
    let target = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    let ids = read_ids(&prefix, files, target, "倒排索引", vec![resolved]).await;
    assert_eq!(ids, vec![11]);
}

/// Special characters from the jieba analyzer do not leak into the output
/// schema when the caller projected the text column itself.
#[tokio::test]
async fn projected_text_column_is_preserved() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let files = write(&prefix, &batch(&[(7, "hello world")])).await;
    let index_prefix = format!("{prefix}/_text_index/body/-5/0");
    let resolved = build_split(&index_prefix, files.clone()).await;

    let config = LakeSoulIOConfig::builder()
        .with_prefix(prefix.clone())
        .with_files(files)
        .with_schema(schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_thread_num(1)
        .with_option("text_search_column", "body")
        .with_option("text_search_query", "hello")
        .with_option("text_search_top_k", "10")
        .with_resolved_index_shards(vec![resolved])
        .build();
    let mut reader = LakeSoulReader::new(config).unwrap();
    reader.start().await.unwrap();
    while let Some(record) = reader.next_rb().await {
        let record = record.unwrap();
        assert_eq!(
            record
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec!["id", "body"]
        );
        let texts = record
            .column_by_name("body")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(texts.value(0), "hello world");
    }
}

/// Read index-only `(id, score)` rows, optionally excluding tail-touched PKs.
async fn read_index_only_scores(
    prefix: &str,
    files: Vec<String>,
    target: SchemaRef,
    top_k: usize,
    excluded: Option<&str>,
) -> Vec<(u64, f32)> {
    let resolved =
        build_split(&format!("{prefix}/_text_index/body/-5/0"), files.clone()).await;
    let mut builder = LakeSoulIOConfig::builder()
        .with_prefix(prefix.to_string())
        .with_files(files)
        .with_schema(target)
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_thread_num(1)
        .with_batch_size(8)
        .with_option("text_search_column", "body")
        .with_option("text_search_query", "apple")
        .with_option("text_search_top_k", top_k.to_string())
        .with_option("text_search_scores", "true")
        .with_option("text_search_index_only", "true")
        .with_option("text_search_expected_tokenizer", "jieba")
        .with_option("text_search_expected_positions", "true")
        .with_option("text_search_expected_stored", "false")
        .with_resolved_index_shards(vec![resolved]);
    if let Some(excluded) = excluded {
        builder = builder.with_option("text_search_excluded_pks", excluded);
    }
    let mut reader = LakeSoulReader::new(builder.build()).unwrap();
    reader.start().await.unwrap();
    let mut rows = Vec::new();
    while let Some(record) = reader.next_rb().await {
        let record = record.unwrap();
        let ids = record
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let scores = record
            .column_by_name(TEXT_SCORE_FIELD)
            .unwrap()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        for row in 0..record.num_rows() {
            rows.push((ids.value(row), scores.value(row)));
        }
    }
    rows.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    rows
}

/// Read an index-only PK/score search against an explicit resolved shard.
///
/// Unlike [`read_index_only_scores`], this keeps a caller-built multi-group
/// commit (including its mutation chain) instead of rebuilding a single
/// exact-cover split from `files`.
async fn read_index_only_scores_with_resolved(
    prefix: &str,
    files: Vec<String>,
    target: SchemaRef,
    query: &str,
    top_k: usize,
    resolved: Vec<ResolvedIndex>,
) -> Vec<(u64, f32)> {
    let config = LakeSoulIOConfig::builder()
        .with_prefix(prefix.to_string())
        .with_files(files)
        .with_schema(target)
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_thread_num(1)
        .with_batch_size(8)
        .with_option("text_search_column", "body")
        .with_option("text_search_query", query)
        .with_option("text_search_top_k", top_k.to_string())
        .with_option("text_search_scores", "true")
        .with_option("text_search_index_only", "true")
        .with_option("text_search_expected_tokenizer", "jieba")
        .with_option("text_search_expected_positions", "true")
        .with_option("text_search_expected_stored", "false")
        .with_resolved_index_shards(resolved)
        .build();
    let mut reader = LakeSoulReader::new(config).unwrap();
    reader.start().await.unwrap();
    let mut rows = Vec::new();
    while let Some(record) = reader.next_rb().await {
        let record = record.unwrap();
        let ids = record
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let scores = record
            .column_by_name(TEXT_SCORE_FIELD)
            .unwrap()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        for row in 0..record.num_rows() {
            rows.push((ids.value(row), scores.value(row)));
        }
    }
    rows.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    rows
}

/// The internal tail-touched exclusion option removes PKs inside the index
/// collector before top-k truncation: excluding the best candidate must
/// return the next-best document, not an empty result or a short top-k.
#[tokio::test]
async fn excluded_primary_keys_are_filtered_before_index_only_top_k() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let files = write(
        &prefix,
        &batch(&[
            (1, "apple"),
            (2, "apple apple"),
            (3, "apple apple apple apple apple"),
        ]),
    )
    .await;
    let target = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new(TEXT_SCORE_FIELD, DataType::Float32, true),
    ]));
    let all =
        read_index_only_scores(&prefix, files.clone(), target.clone(), 3, None).await;
    assert_eq!(
        all.len(),
        3,
        "all three documents must be candidates: {all:?}"
    );
    let top_id = all[0].0;
    let second_id = all[1].0;
    assert!(
        all[0].1 > all[1].1,
        "candidates need distinct scores: {all:?}"
    );

    let excluded = read_index_only_scores(
        &prefix,
        files.clone(),
        target.clone(),
        1,
        Some(&top_id.to_string()),
    )
    .await;
    assert_eq!(
        excluded.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![second_id],
        "the excluded top candidate must not consume the single top-k slot: {excluded:?}"
    );

    let all_excluded =
        read_index_only_scores(&prefix, files, target, 1, Some("1,2,3")).await;
    assert!(all_excluded.is_empty(), "all-excluded query must be empty");
}

/// Long document text: every row contains the query term `apple` and enough
/// filler bytes that a small split target forces several splits.
fn long_document(id: u64) -> String {
    let filler = "lorem ipsum dolor sit amet consectetur adipiscing elit ";
    let mut text = String::from("apple ");
    for _ in 0..24 {
        text.push_str(filler);
    }
    text.push_str(&format!("document{id}"));
    text
}

/// Long document with a caller-controlled leading phrase and no other query
/// terms in the filler, so multi-term tests can separate the document groups.
fn indexed_document(id: u64, leading: &str) -> String {
    let filler = "lorem ipsum dolor sit amet consectetur adipiscing elit ";
    let mut text = String::from(leading);
    text.push(' ');
    for _ in 0..24 {
        text.push_str(filler);
    }
    text.push_str(&format!("document{id}"));
    text
}

fn long_batch(rows: &[(u64, String)]) -> RecordBatch {
    let borrowed: Vec<(u64, &str)> =
        rows.iter().map(|(id, text)| (*id, text.as_str())).collect();
    batch(&borrowed)
}

async fn write_long_documents(prefix: &str, count: u64) -> Vec<String> {
    let rows: Vec<(u64, String)> =
        (1..=count).map(|id| (id, long_document(id))).collect();
    write(prefix, &long_batch(&rows)).await
}

fn resolved_from_outcome(outcome: &TextBuildOutcome, version: u64) -> ResolvedIndex {
    ResolvedIndex {
        kind: IndexKind::Text,
        index_prefix: outcome.index_prefix.clone(),
        commit_id: 1,
        generation: 1,
        version,
        header: outcome.header.clone(),
        segments: outcome.segments_json().unwrap(),
        mutation_head: None,
        mutation_records: 0,
    }
}

fn write_raw_parquet(path: &std::path::Path, rows: &[(u64, String)]) {
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema(), None).unwrap();
    writer.write(&long_batch(rows)).unwrap();
    writer.close().unwrap();
}

/// An ordered build over many documents rotates splits at the configured
/// target, writes one build group, and keeps every document searchable.
#[tokio::test]
async fn ordered_build_rotates_splits_and_preserves_search_results() {
    const DOCS: u64 = 160;
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let index_prefix = format!("{prefix}/_text_index/body/-5/0");
    let files = write_long_documents(&prefix, DOCS).await;

    let outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_split_target_bytes(64 * 1024)
    .build()
    .await
    .unwrap();
    assert_eq!(
        outcome.index_prefix.trim_end_matches('/'),
        index_prefix.trim_end_matches('/')
    );
    let splits = &outcome.new_splits;
    assert!(
        splits.len() > 1,
        "a 64KiB target over ordered long documents must rotate splits: \
         {} part(s)",
        splits.len()
    );
    let build_id = splits[0].build_id.clone();
    assert!(!build_id.is_empty(), "a new build must carry a build id");
    let part_count = splits.len() as u32;
    let mut total_docs = 0u64;
    for (index, split) in splits.iter().enumerate() {
        assert_eq!(split.build_id, build_id);
        assert_eq!(split.part_index, index as u32);
        assert_eq!(split.part_count, part_count);
        assert_eq!(split.data_files, files);
        assert!(split.clean_chain, "ordered rebuild must be clean");
        assert!(!split.cdc_visibility_complete);
        assert!(!split.cdc_delta);
        assert!(split.cdc_change_column.is_none());
        assert!(
            split.num_docs > 0,
            "a part must index at least one document"
        );
        assert!(split.file_size > 0);
        let key_min = split.key_min.expect("ordered split records key_min");
        let key_max = split.key_max.expect("ordered split records key_max");
        assert!(key_min <= key_max);
        if index > 0 {
            let previous_max = splits[index - 1].key_max.unwrap();
            assert!(
                previous_max < key_min,
                "split key ranges must be strictly increasing: \
                 {previous_max} !< {key_min}"
            );
        }
        total_docs += split.num_docs;
        let split_path = format!(
            "{}/{}",
            outcome.index_prefix.trim_end_matches('/'),
            split.filename
        );
        assert!(
            std::path::Path::new(&split_path).is_file(),
            "split bundle must exist: {split_path}"
        );
    }
    assert_eq!(splits.first().unwrap().key_min, Some(1));
    assert_eq!(splits.last().unwrap().key_max, Some(DOCS));
    assert_eq!(total_docs, DOCS);

    let split_files = std::fs::read_dir(outcome.index_prefix.trim_end_matches('/'))
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_name().to_string_lossy().ends_with(".split"))
        .count();
    assert_eq!(
        split_files,
        splits.len(),
        "no extra split objects may be left behind"
    );

    let resolved = resolved_from_outcome(&outcome, 1);
    let target = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    let ids = read_ids_top_k(
        &prefix,
        files,
        target,
        "apple",
        DOCS as usize + 10,
        vec![resolved],
    )
    .await;
    assert_eq!(
        ids.len(),
        DOCS as usize,
        "every indexed document must be returned exactly once"
    );
    let mut sorted = ids;
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=DOCS).collect::<Vec<_>>());
}

/// `split_target_bytes = 0` disables rotation even when the data would
/// otherwise produce several splits.
#[tokio::test]
async fn zero_split_target_keeps_one_split() {
    const DOCS: u64 = 160;
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let files = write_long_documents(&prefix, DOCS).await;

    let outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_split_target_bytes(0)
    .build()
    .await
    .unwrap();
    let splits = &outcome.new_splits;
    assert_eq!(
        splits.len(),
        1,
        "target 0 must disable multi-split rotation"
    );
    let split = &splits[0];
    assert_eq!(split.part_index, 0);
    assert_eq!(split.part_count, 1);
    assert!(!split.build_id.is_empty());
    assert_eq!(split.key_min, Some(1));
    assert_eq!(split.key_max, Some(DOCS));
    assert_eq!(split.num_docs, DOCS);
    assert!(split.clean_chain);
    assert_eq!(split.data_files, files);
    let split_path = format!(
        "{}/{}",
        outcome.index_prefix.trim_end_matches('/'),
        split.filename
    );
    assert!(std::path::Path::new(&split_path).is_file());

    let resolved = resolved_from_outcome(&outcome, 1);
    let target = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    let mut ids = read_ids_top_k(
        &prefix,
        files,
        target,
        "apple",
        DOCS as usize + 10,
        vec![resolved],
    )
    .await;
    ids.sort_unstable();
    assert_eq!(ids, (1..=DOCS).collect::<Vec<_>>());
}

/// A non-increasing key after at least one uploaded split must fall back to
/// one upsert split and delete every split the ordered attempt uploaded.
#[tokio::test]
async fn unordered_input_falls_back_and_removes_uploaded_splits() {
    const DOCS: u64 = 160;
    let dir = tempfile::tempdir().unwrap();
    let tmp_path = dir.path().to_string_lossy().into_owned();
    let parquet_path = format!("{tmp_path}/part-unsorted_0000.parquet");
    let mut rows: Vec<(u64, String)> =
        (1..=DOCS).map(|id| (id, long_document(id))).collect();
    // A key below the previous maximum arrives after the first splits have
    // already been uploaded, triggering the unordered fallback.
    rows.push((DOCS / 2, long_document(DOCS / 2)));
    write_raw_parquet(std::path::Path::new(&parquet_path), &rows);

    let files = vec![parquet_path];
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let outcome = TextShardIndexBuilder::new(
        store.clone(),
        config(),
        files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_split_target_bytes(64 * 1024)
    .build()
    .await
    .unwrap();
    assert_eq!(
        outcome.index_prefix.trim_end_matches('/'),
        format!("{tmp_path}/_text_index/body/-5/0")
    );
    let splits = &outcome.new_splits;
    assert_eq!(
        splits.len(),
        1,
        "unordered input must fall back to one upsert split"
    );
    let split = &splits[0];
    assert_eq!(split.part_index, 0);
    assert_eq!(split.part_count, 1);
    assert!(!split.build_id.is_empty());
    assert_eq!(split.key_min, None);
    assert_eq!(split.key_max, None);
    assert!(!split.clean_chain);
    assert!(!split.cdc_visibility_complete);
    assert!(!split.cdc_delta);
    assert_eq!(split.data_files, files);
    assert_eq!(
        split.num_docs, DOCS,
        "the upsert fallback keeps one live document per primary key"
    );

    let objects: Vec<_> = store.list(None).try_collect().await.unwrap();
    assert_eq!(
        objects.len(),
        1,
        "split bundles uploaded before the fallback must be deleted: {objects:?}"
    );
    assert!(
        objects[0].location.to_string().ends_with(&split.filename),
        "the only remaining object must be the fallback split: {:?}",
        objects[0].location
    );
    assert_eq!(objects[0].size, split.file_size);
}

/// An empty input publishes one empty build-group split; a build with no
/// active data files publishes nothing, preserving the existing contract.
#[tokio::test]
async fn empty_build_publishes_one_empty_group_split() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let index_prefix = format!("{prefix}/_text_index/body/-5/0");
    let files = write(&prefix, &batch(&[(1, ""), (2, "")])).await;

    let outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_split_target_bytes(64 * 1024)
    .build()
    .await
    .unwrap();
    assert_eq!(
        outcome.index_prefix.trim_end_matches('/'),
        index_prefix.trim_end_matches('/')
    );
    assert_eq!(outcome.new_splits.len(), 1);
    let split = &outcome.new_splits[0];
    assert_eq!(split.num_docs, 0);
    assert!(!split.build_id.is_empty());
    assert_eq!(split.part_index, 0);
    assert_eq!(split.part_count, 1);
    assert_eq!(split.key_min, None);
    assert_eq!(split.key_max, None);
    assert_eq!(split.data_files, files);
    assert!(split.clean_chain);
    assert!(!split.cdc_visibility_complete);
    assert!(!split.cdc_delta);
    let split_path = format!(
        "{}/{}",
        outcome.index_prefix.trim_end_matches('/'),
        split.filename
    );
    assert!(std::path::Path::new(&split_path).is_file());

    // No active data files: the existing builder contract publishes no split.
    let empty_outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        Vec::new(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_split_target_bytes(64 * 1024)
    .build()
    .await
    .unwrap();
    assert!(empty_outcome.new_splits.is_empty());
    assert!(empty_outcome.mutation_keys.is_empty());
}

/// An append-only delta extends a clean multi-split base: the base membership
/// proof opens every prepared part and keeps the clean chain.
#[tokio::test]
async fn append_only_delta_extends_clean_multi_split_base() {
    const BASE_DOCS: u64 = 160;
    const DELTA_DOCS: u64 = 10;
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let base_files = write_long_documents(&prefix, BASE_DOCS).await;
    let base_outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        base_files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_split_target_bytes(64 * 1024)
    .build()
    .await
    .unwrap();
    assert!(base_outcome.new_splits.len() > 1);
    let base = resolved_from_outcome(&base_outcome, 1);

    let rows: Vec<(u64, String)> = (BASE_DOCS + 1..=BASE_DOCS + DELTA_DOCS)
        .map(|id| (id, long_document(id)))
        .collect();
    let delta_files = write(&prefix, &long_batch(&rows)).await;
    let delta_outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        delta_files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_base(base.clone())
    .with_split_target_bytes(64 * 1024)
    .build()
    .await
    .unwrap();
    assert!(
        delta_outcome.mutation_keys.is_empty(),
        "a disjoint append-only delta must not start a mutation chain"
    );
    assert_eq!(delta_outcome.new_splits.len(), 1);
    let split = &delta_outcome.new_splits[0];
    assert!(!split.build_id.is_empty());
    assert_ne!(split.build_id, base_outcome.new_splits[0].build_id);
    assert_eq!(split.part_index, 0);
    assert_eq!(split.part_count, 1);
    assert!(split.clean_chain, "disjoint keys keep the clean chain");
    assert_eq!(split.key_min, Some(BASE_DOCS + 1));
    assert_eq!(split.key_max, Some(BASE_DOCS + DELTA_DOCS));
    assert_eq!(split.data_files, delta_files);

    // The base and the delta groups together still answer every document.
    let mut segments = base.segments.as_array().cloned().unwrap_or_default();
    segments.extend(
        delta_outcome
            .segments_json()
            .unwrap()
            .as_array()
            .cloned()
            .unwrap_or_default(),
    );
    let combined = ResolvedIndex {
        kind: IndexKind::Text,
        index_prefix: base.index_prefix.clone(),
        commit_id: 2,
        generation: 1,
        version: 2,
        header: base.header.clone(),
        segments: serde_json::Value::Array(segments),
        mutation_head: None,
        mutation_records: 0,
    };
    let all_files: Vec<String> = base_files
        .iter()
        .chain(delta_files.iter())
        .cloned()
        .collect();
    let target = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    let mut ids = read_ids_top_k(
        &prefix,
        all_files,
        target,
        "apple",
        BASE_DOCS as usize + DELTA_DOCS as usize + 10,
        vec![combined],
    )
    .await;
    ids.sort_unstable();
    assert_eq!(ids, (1..=BASE_DOCS + DELTA_DOCS).collect::<Vec<_>>());
}

/// An overlapping delta on top of a clean multi-part base publishes a
/// multi-part mutation-backed group: every touched key (including the
/// empty-text row) enters the mutation chain, stale base copies are hidden
/// before top-k, and both verified and index-only reads return the live rows.
#[tokio::test]
async fn multi_split_overlapping_delta_publishes_mutation_and_hides_base_rows() {
    use lakesoul_io::index::mutation::text_mutation_key;
    use lakesoul_text::{text_index_only_cover, text_mutation_incremental_ready};
    use lakesoul_vector::rabitq::mutation::{MutationBatch, delta_filename, write_delta};
    use lakesoul_vector::rabitq::segment::IndexStore;

    const BASE_DOCS: u64 = 120;
    const OVERLAP: u64 = 30;
    const EMPTY_KEY: u64 = 31;
    const NEW_START: u64 = 121;
    const NEW_END: u64 = 150;

    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let base_files = write_long_documents(&prefix, BASE_DOCS).await;
    let base_outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        base_files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_split_target_bytes(64 * 1024)
    .build()
    .await
    .unwrap();
    assert!(
        base_outcome.new_splits.len() > 1,
        "the base must be a real multi-part build group"
    );
    assert!(
        base_outcome
            .new_splits
            .iter()
            .all(|split| split.clean_chain),
        "ordered rebuild must be clean"
    );
    let base = resolved_from_outcome(&base_outcome, 1);
    assert!(text_index_only_cover(
        &base_outcome.new_splits,
        &base_files,
        None
    ));

    // One ordered delta that overlaps the base (ids 1..=OVERLAP and 31 with
    // empty text) and appends new keys.  Its raw text is large enough to
    // rotate into several parts at the smaller delta target.
    let mut rows: Vec<(u64, String)> = (1..=OVERLAP)
        .map(|id| (id, indexed_document(id, "banana bread")))
        .collect();
    rows.push((EMPTY_KEY, String::new()));
    rows.extend(
        (NEW_START..=NEW_END).map(|id| (id, indexed_document(id, "apple crisp"))),
    );
    let delta_files = write(&prefix, &long_batch(&rows)).await;
    let delta_outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        delta_files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_base(base.clone())
    .with_split_target_bytes(32 * 1024)
    .build()
    .await
    .unwrap();
    let mut expected_mutation_keys: Vec<u64> = (1..=EMPTY_KEY).collect();
    expected_mutation_keys.extend(NEW_START..=NEW_END);
    assert_eq!(
        delta_outcome.mutation_keys, expected_mutation_keys,
        "every delta key (including the empty-text row) must enter the mutation chain"
    );
    assert!(
        delta_outcome.new_splits.len() > 1,
        "the overlapping delta itself must rotate into multiple parts"
    );
    for (index, split) in delta_outcome.new_splits.iter().enumerate() {
        assert_eq!(split.build_id, delta_outcome.new_splits[0].build_id);
        assert_eq!(split.part_index, index as u32);
        assert_eq!(split.part_count, delta_outcome.new_splits.len() as u32);
        assert_eq!(split.data_files, delta_files);
        assert!(!split.clean_chain, "overlapping delta is not clean");
        assert!(!split.cdc_visibility_complete);
        assert!(!split.cdc_delta);
        assert!(split.key_min.is_some() && split.key_max.is_some());
    }
    // The metadata commit path stamps the new commit revision on every part.
    let mut delta_splits = delta_outcome.new_splits;
    for split in &mut delta_splits {
        split.birth_version = 2;
    }
    let mut all_splits = base_outcome.new_splits.clone();
    all_splits.extend(delta_splits.iter().cloned());
    let all_files: Vec<String> = base_files
        .iter()
        .chain(delta_files.iter())
        .cloned()
        .collect();
    assert!(
        !text_index_only_cover(&all_splits, &all_files, None),
        "a mutation-backed commit must not use the clean-chain proof"
    );
    assert!(
        !text_mutation_incremental_ready(&all_splits, &all_files, None, None, 0, 2),
        "a mutation-backed commit requires its sidecar"
    );

    // Stamp the delta revision and publish the mutation sidecar exactly as
    // the metadata commit path does.
    let mutation_key = delta_filename(1, "multi-split-overlap");
    let mutation_keys: Vec<_> = expected_mutation_keys
        .iter()
        .copied()
        .map(text_mutation_key)
        .collect();
    write_delta(
        &IndexStore::new(
            Arc::new(LocalFileSystem::new()),
            base.index_prefix.trim_end_matches('/').to_string(),
        ),
        &mutation_key,
        &MutationBatch::new(2, None, mutation_keys),
    )
    .await
    .unwrap();
    let mut combined_segments = base.segments.as_array().cloned().unwrap_or_default();
    for split in &delta_splits {
        combined_segments.push(serde_json::to_value(split).unwrap());
    }
    let combined = ResolvedIndex {
        kind: IndexKind::Text,
        index_prefix: base.index_prefix.clone(),
        commit_id: 2,
        generation: 1,
        version: 2,
        header: base.header.clone(),
        segments: serde_json::Value::Array(combined_segments),
        mutation_head: Some(mutation_key.clone()),
        mutation_records: 1,
    };
    assert!(text_mutation_incremental_ready(
        &all_splits,
        &all_files,
        None,
        Some(mutation_key.as_str()),
        1,
        2
    ));

    let target = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    // The index-only fast path requires a PK/score-only schema with the score
    // column declared up front; the verified path appends it when omitted.
    let score_target = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new(TEXT_SCORE_FIELD, DataType::Float32, true),
    ]));
    let mut expected_apple: Vec<u64> = (EMPTY_KEY + 1..=BASE_DOCS).collect();
    expected_apple.extend(NEW_START..=NEW_END);
    let mut apple_ids = read_ids_top_k(
        &prefix,
        all_files.clone(),
        target.clone(),
        "apple",
        200,
        vec![combined.clone()],
    )
    .await;
    apple_ids.sort_unstable();
    assert_eq!(
        apple_ids, expected_apple,
        "stale base rows (including the emptied key) must be hidden and new rows visible"
    );
    let mut banana_ids = read_ids_top_k(
        &prefix,
        all_files.clone(),
        target.clone(),
        "banana",
        200,
        vec![combined.clone()],
    )
    .await;
    banana_ids.sort_unstable();
    assert_eq!(
        banana_ids,
        (1..=OVERLAP).collect::<Vec<_>>(),
        "only the live delta versions match banana"
    );

    // Index-only PK/score reads must apply the same mutation chain before
    // building candidates.  Top-10 scores must match the verified score path.
    let (_, verified_top) = read_scored(
        &prefix,
        all_files.clone(),
        target.clone(),
        "apple",
        vec![combined.clone()],
    )
    .await;
    let index_only_top = read_index_only_scores_with_resolved(
        &prefix,
        all_files.clone(),
        score_target.clone(),
        "apple",
        10,
        vec![combined.clone()],
    )
    .await;
    assert_eq!(index_only_top.len(), verified_top.len().min(10));
    let verified_by_id: std::collections::HashMap<u64, f32> =
        verified_top.into_iter().collect();
    for (id, score) in &index_only_top {
        let verified = verified_by_id.get(id).unwrap_or_else(|| {
            panic!("index-only returned id {id} absent from verified top-k")
        });
        assert!(
            (verified - score).abs() < 1e-5,
            "score mismatch for id {id}: verified={verified} index_only={score}"
        );
    }
    let mut index_only_all = read_index_only_scores_with_resolved(
        &prefix,
        all_files.clone(),
        score_target,
        "apple",
        200,
        vec![combined.clone()],
    )
    .await;
    index_only_all.sort_by_key(|(id, _)| *id);
    assert_eq!(
        index_only_all.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_apple,
        "index-only must return exactly the live apple rows"
    );
    assert!(
        index_only_all.iter().all(|(_, score)| *score > 0.0),
        "live index-only candidates must carry positive scores"
    );
}

/// CDC full rebuilds ignore the split target and stay single-split, keeping
/// the CDC proof and index-only combinations on the singleton shape.
#[tokio::test]
async fn cdc_full_rebuild_ignores_split_target() {
    const DOCS: u64 = 120;
    let dir = tempfile::tempdir().unwrap();
    let prefix = dir.path().to_string_lossy().into_owned();
    let index_prefix = format!("{prefix}/_text_index/body/-5/0");
    let rows: Vec<(u64, String)> = (1..=DOCS).map(|id| (id, long_document(id))).collect();
    let borrowed: Vec<(u64, &str, &str)> = rows
        .iter()
        .map(|(id, text)| (*id, text.as_str(), "insert"))
        .collect();
    let files = write_cdc(&prefix, &cdc_batch(&borrowed)).await;

    let outcome = TextShardIndexBuilder::new(
        Arc::new(LocalFileSystem::new()),
        config(),
        files.clone(),
        "id".to_string(),
        SecretMap::new(),
        None,
    )
    .with_cdc_column("op")
    .with_split_target_bytes(64 * 1024)
    .build()
    .await
    .unwrap();
    assert_eq!(
        outcome.index_prefix.trim_end_matches('/'),
        index_prefix.trim_end_matches('/')
    );
    assert_eq!(
        outcome.new_splits.len(),
        1,
        "CDC full rebuilds must stay single-split"
    );
    let split = &outcome.new_splits[0];
    assert_eq!(split.num_docs, DOCS);
    assert_eq!(split.part_index, 0);
    assert_eq!(split.part_count, 1);
    assert!(!split.build_id.is_empty());
    assert_eq!(split.key_min, Some(1));
    assert_eq!(split.key_max, Some(DOCS));
    assert!(split.cdc_visibility_complete);
    assert!(!split.cdc_delta);
    assert!(!split.clean_chain);
    assert_eq!(split.data_files, files);
}
