// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! End-to-end: build text index splits from parquet data and search them
//! through `LakeSoulReader` with exact candidate verification.

use std::sync::Arc;

use arrow_array::{ArrayRef, Float32Array, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use lakesoul_io::config::LakeSoulIOConfig;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::reader::LakeSoulReader;
use lakesoul_io::text::builder::TextShardIndexBuilder;
use lakesoul_io::text::verify::TEXT_SCORE_FIELD;
use lakesoul_io::writer::create_writer_with_io_config;
use lakesoul_text::TextIndexConfig;
use object_store::local::LocalFileSystem;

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
    ids.sort_unstable();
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
