// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Text search through DataFusion SQL.
//!
//! `WHERE text_match(column, query) LIMIT k` is rewritten by
//! [`TextSearchPushdownRule`](crate::planner::text_search_rule::TextSearchPushdownRule)
//! into a scan over the text index candidates; the rewritten exact predicate
//! above the scan removes stale candidates.  These tests cover the SQL
//! surface end-to-end against real tables (index built by the write path).

use std::sync::Arc;

use arrow::array::{
    Array, Float32Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::context::SessionContext;
use lakesoul_io::config::{
    LakeSoulIOConfigBuilder, OPTION_KEY_CDC_COLUMN, OPTION_KEY_STABLE_SORT,
};
use lakesoul_metadata::MetaDataClient;

use crate::cli::CoreArgs;
use crate::lakesoul_table::LakeSoulTable;
use crate::tests::{
    catch_up_text_index, create_cdc_table_with_text_index,
    create_cdc_table_with_text_index_mode, create_table_with_text_index,
    create_table_with_text_index_mode,
};

fn text_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
    ]))
}

fn text_configs() -> Vec<crate::text_index::TextIndexTableConfig> {
    vec![crate::text_index::TextIndexTableConfig {
        column: "body".to_string(),
        name: None,
        params: crate::text_index::TextIndexParams {
            tokenizer: "jieba".to_string(),
            with_positions: true,
            stored: false,
        },
        management: crate::index::IndexManagementConfig {
            rebuild_mode: "auto".to_string(),
            max_delta_ratio: 1.0,
            shard_max_delta_ratio: 0.1,
            gc_enabled: true,
            gc_grace_seconds: 3600,
            gc_keep_generations: 1,
        },
    }]
}

fn text_configs_with_management(
    rebuild_mode: &str,
    max_delta_ratio: f32,
) -> Vec<crate::text_index::TextIndexTableConfig> {
    let mut configs = text_configs();
    configs[0].management.rebuild_mode = rebuild_mode.to_string();
    configs[0].management.max_delta_ratio = max_delta_ratio;
    configs
}

fn batch(rows: &[(u64, &str)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _)| *id).collect();
    let texts: Vec<&str> = rows.iter().map(|(_, text)| *text).collect();
    RecordBatch::try_new(
        text_schema(),
        vec![
            Arc::new(UInt64Array::from(ids)),
            Arc::new(StringArray::from(texts)),
        ],
    )
    .unwrap()
}

fn int64_text_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
    ]))
}

fn int64_batch(rows: &[(i64, &str)]) -> RecordBatch {
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let texts: Vec<&str> = rows.iter().map(|(_, text)| *text).collect();
    RecordBatch::try_new(
        int64_text_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(texts)),
        ],
    )
    .unwrap()
}

fn tagged_text_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("tag", DataType::Utf8, true),
    ]))
}

fn tagged_batch(rows: &[(u64, &str, &str)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _, _)| *id).collect();
    let bodies: Vec<&str> = rows.iter().map(|(_, body, _)| *body).collect();
    let tags: Vec<&str> = rows.iter().map(|(_, _, tag)| *tag).collect();
    RecordBatch::try_new(
        tagged_text_schema(),
        vec![
            Arc::new(UInt64Array::from(ids)),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(tags)),
        ],
    )
    .unwrap()
}

fn cdc_text_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
    ]))
}

fn cdc_batch(rows: &[(u64, &str, &str)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _, _)| *id).collect();
    let bodies: Vec<&str> = rows.iter().map(|(_, body, _)| *body).collect();
    let ops: Vec<&str> = rows.iter().map(|(_, _, op)| *op).collect();
    RecordBatch::try_new(
        cdc_text_schema(),
        vec![
            Arc::new(UInt64Array::from(ids)),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(ops)),
        ],
    )
    .unwrap()
}

/// CDC table with an extra non-indexed payload column, to exercise
/// multi-column/all-column/body-only wide projections on a mutation-backed
/// prefix plus a pending tail.
fn cdc_tagged_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("tag", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
    ]))
}

fn cdc_tagged_batch(rows: &[(u64, &str, &str, &str)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _, _, _)| *id).collect();
    let bodies: Vec<&str> = rows.iter().map(|(_, body, _, _)| *body).collect();
    let tags: Vec<&str> = rows.iter().map(|(_, _, tag, _)| *tag).collect();
    let ops: Vec<&str> = rows.iter().map(|(_, _, _, op)| *op).collect();
    RecordBatch::try_new(
        cdc_tagged_schema(),
        vec![
            Arc::new(UInt64Array::from(ids)),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(tags)),
            Arc::new(StringArray::from(ops)),
        ],
    )
    .unwrap()
}

fn cdc_int64_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
    ]))
}

fn cdc_int64_batch(rows: &[(i64, &str, &str)]) -> RecordBatch {
    let ids: Vec<i64> = rows.iter().map(|(id, _, _)| *id).collect();
    let bodies: Vec<&str> = rows.iter().map(|(_, body, _)| *body).collect();
    let ops: Vec<&str> = rows.iter().map(|(_, _, op)| *op).collect();
    RecordBatch::try_new(
        cdc_int64_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(ops)),
        ],
    )
    .unwrap()
}

fn cdc_two_ops_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
        Field::new("op2", DataType::Utf8, true),
    ]))
}

fn cdc_two_ops_batch(rows: &[(u64, &str, &str, &str)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _, _, _)| *id).collect();
    let bodies: Vec<&str> = rows.iter().map(|(_, body, _, _)| *body).collect();
    let ops: Vec<&str> = rows.iter().map(|(_, _, op, _)| *op).collect();
    let op2s: Vec<&str> = rows.iter().map(|(_, _, _, op2)| *op2).collect();
    RecordBatch::try_new(
        cdc_two_ops_schema(),
        vec![
            Arc::new(UInt64Array::from(ids)),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(ops)),
            Arc::new(StringArray::from(op2s)),
        ],
    )
    .unwrap()
}

fn cdc_text_partitioned_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
        Field::new("dt", DataType::Utf8, false),
    ]))
}

fn cdc_partitioned_batch(rows: &[(u64, &str, &str, &str)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _, _, _)| *id).collect();
    let bodies: Vec<&str> = rows.iter().map(|(_, body, _, _)| *body).collect();
    let ops: Vec<&str> = rows.iter().map(|(_, _, op, _)| *op).collect();
    let partitions: Vec<&str> = rows.iter().map(|(_, _, _, dt)| *dt).collect();
    RecordBatch::try_new(
        cdc_text_partitioned_schema(),
        vec![
            Arc::new(UInt64Array::from(ids)),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(ops)),
            Arc::new(StringArray::from(partitions)),
        ],
    )
    .unwrap()
}

fn clean_table_dir(table_name: &str) {
    let path = std::path::Path::new("default").join(table_name);
    let _ = std::fs::remove_dir_all(&path);
}

fn default_args() -> CoreArgs {
    CoreArgs {
        warehouse_prefix: None,
        endpoint: None,
        s3_bucket: None,
        s3_access_key: None,
        s3_secret_key: None,
        s3_virtual_host_style: false,
        worker_threads: 2,
    }
}

/// Number of uploaded split files of a table.
fn split_count(table_name: &str) -> usize {
    let root = std::env::current_dir()
        .unwrap()
        .join("default")
        .join(table_name)
        .join("_text_index");
    let mut count = 0usize;
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.to_string_lossy().ends_with(".split") {
                count += 1;
            }
        }
    }
    count
}

/// Latest committed text shard view for a single-bucket test table.
async fn latest_text_commit(
    client: &Arc<MetaDataClient>,
    table_name: &str,
) -> lakesoul_metadata::index_catalog::IndexCommitView<lakesoul_text::TextSplitEntry> {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("text index commit")
}

async fn explain_plan(ctx: &Arc<SessionContext>, sql: &str) -> String {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut text = String::new();
    for batch in &batches {
        for col in batch.columns() {
            for row in 0..batch.num_rows() {
                text.push_str(
                    &array_value_to_string(col.as_ref(), row).unwrap_or_default(),
                );
                text.push('\n');
            }
        }
    }
    text
}

async fn query_ids(ctx: &Arc<SessionContext>, sql: &str) -> Vec<u64> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut ids = Vec::new();
    for batch in &batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        ids.extend(values.values().iter().copied());
    }
    ids.sort_unstable();
    ids
}

/// Collect `(id, score)` pairs preserving the result order.
async fn query_id_scores(ctx: &Arc<SessionContext>, sql: &str) -> Vec<(u64, f32)> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let scores = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), scores.value(row)));
        }
    }
    rows
}

/// Collect the first column preserving the result order.
async fn query_ids_in_order(ctx: &Arc<SessionContext>, sql: &str) -> Vec<u64> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut ids = Vec::new();
    for batch in &batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        ids.extend(values.values().iter().copied());
    }
    ids
}

/// Collect `(id, body, score)` triples preserving the result order for
/// wide-projection queries that also expose the text score.
async fn query_id_body_scores(
    ctx: &Arc<SessionContext>,
    sql: &str,
) -> Vec<(u64, String, f32)> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let bodies = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let scores = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let body = if bodies.is_null(row) {
                String::new()
            } else {
                bodies.value(row).to_string()
            };
            rows.push((ids.value(row), body, scores.value(row)));
        }
    }
    rows
}

/// Collect the first (body-only) column sorted, for projection comparisons.
async fn query_bodies(ctx: &Arc<SessionContext>, sql: &str) -> Vec<String> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut bodies = Vec::new();
    for batch in &batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            bodies.push(if values.is_null(row) {
                String::new()
            } else {
                values.value(row).to_string()
            });
        }
    }
    bodies.sort();
    bodies
}

/// Collect every projected cell as a string, preserving result order, so
/// wide-projection tests can compare arbitrary column subsets.
async fn query_rows_as_strings(ctx: &Arc<SessionContext>, sql: &str) -> Vec<Vec<String>> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let mut cells = Vec::with_capacity(batch.num_columns());
            for col in batch.columns() {
                cells.push(array_value_to_string(col.as_ref(), row).unwrap_or_default());
            }
            rows.push(cells);
        }
    }
    rows
}

/// Collect `(id, body)` pairs sorted by id for wide-projection assertions.
async fn query_id_bodies(ctx: &Arc<SessionContext>, sql: &str) -> Vec<(u64, String)> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let bodies = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let body = if bodies.is_null(row) {
                String::new()
            } else {
                bodies.value(row).to_string()
            };
            rows.push((ids.value(row), body));
        }
    }
    rows.sort_by_key(|(id, _)| *id);
    rows
}

/// Collect `(id, body)` pairs for signed primary keys, sorted by id.
async fn query_id_bodies_i64(ctx: &Arc<SessionContext>, sql: &str) -> Vec<(i64, String)> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let bodies = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let body = if bodies.is_null(row) {
                String::new()
            } else {
                bodies.value(row).to_string()
            };
            rows.push((ids.value(row), body));
        }
    }
    rows.sort_by_key(|(id, _)| *id);
    rows
}

/// Collect the signed first column preserving the result order.
async fn query_ids_i64_in_order(ctx: &Arc<SessionContext>, sql: &str) -> Vec<i64> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut ids = Vec::new();
    for batch in &batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(values.values().iter().copied());
    }
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_text_search_is_exact_over_upserts() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_sql_exact";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();

    // Automatic maintenance is deferred-only: catch the shard up the way the
    // maintenance worker does before querying the published index.
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[
            (1, "apple pie"),
            (2, "banana bread"),
            (3, "机器学习与向量检索"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert!(split_count(table_name) > 0, "text index was not built");

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");

    // English and Chinese queries through SQL.
    let sql = format!("select id from {base} where text_match(body, 'apple') limit 10");
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {sql}")).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec"),
        "plan must use the text-index exec:\n{explain}"
    );
    assert_eq!(query_ids(&ctx, &sql).await, vec![1]);

    let sql =
        format!("select id from {base} where text_match(body, '机器学习') limit 10");
    assert_eq!(query_ids(&ctx, &sql).await, vec![3]);

    // Update id=1 so its current text no longer matches "apple": the stale
    // index candidate must be filtered by the exact predicate.
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "cherry tart")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let sql = format!("select id from {base} where text_match(body, 'apple') limit 10");
    assert!(
        query_ids(&ctx, &sql).await.is_empty(),
        "stale candidate leaked through SQL"
    );
    let sql = format!("select id from {base} where text_match(body, 'cherry') limit 10");
    assert_eq!(query_ids(&ctx, &sql).await, vec![1]);

    // Without LIMIT there is no candidate pushdown (the index path is
    // top-k based); the UDF still answers exactly over a full scan.
    let sql = format!("select id from {base} where text_match(body, 'banana')");
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {sql}")).await;
    assert!(
        !explain.contains("LakeSoulTextSearchExec"),
        "no-LIMIT query must fall back:\n{explain}"
    );
    assert_eq!(query_ids(&ctx, &sql).await, vec![2]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int64_negative_primary_key_wide_projection_matches_exact() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_i64_wide_hybrid";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(int64_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(int64_batch(&[
            (-3, "apple"),
            (-2, "apple"),
            (-1, "apple"),
            (0, "apple"),
            (1, "banana"),
            (2, "cherry"),
            (3, "banana"),
        ]))
        .await
        .unwrap();

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert!(built > 0);
    assert_eq!(split_count(table_name), 1);

    // Tail updates include negative keys, an empty-text update and a new
    // positive key.  The clean prefix stays indexed; the tail is exact.
    table
        .execute_upsert(int64_batch(&[
            (-2, "cherry"),
            (-1, ""),
            (1, "cherry"),
            (4, "apple"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let wide = |term: &str, residual: bool| {
        let residual = if residual { " and id >= -100" } else { "" };
        format!(
            "select id, body from {base} where text_match(body, '{term}'){residual} \
             order by text_score(body, '{term}') desc limit 20"
        )
    };
    // The residual predicate forces the exact whole-query fallback over the
    // same visible rows, providing the reference current bodies.
    for term in ["apple", "cherry", "banana"] {
        let hybrid = query_id_bodies_i64(&ctx, &wide(term, false)).await;
        let exact = query_id_bodies_i64(&ctx, &wide(term, true)).await;
        assert_eq!(
            hybrid, exact,
            "signed-PK wide projection must match exact current rows for '{term}'"
        );
    }
    assert_eq!(
        query_id_bodies_i64(&ctx, &wide("apple", false)).await,
        vec![
            (-3, "apple".to_string()),
            (0, "apple".to_string()),
            (4, "apple".to_string()),
        ],
        "wide materialisation must hide stale negative keys and expose the new row"
    );
    assert_eq!(
        query_id_bodies_i64(&ctx, &wide("cherry", false)).await,
        vec![
            (-2, "cherry".to_string()),
            (1, "cherry".to_string()),
            (2, "cherry".to_string()),
        ],
        "wide materialisation must expose updated negative and positive keys"
    );
    assert_eq!(
        query_ids_i64_in_order(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'cherry') \
                 order by text_score(body, 'cherry') desc limit 10"
            )
        )
        .await,
        vec![-2, 1, 2],
        "signed tie ordering must keep negative keys before positive keys"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_index_compacts_drifted_shards() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_compaction";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // One shard for the whole table, so split counts are unambiguous.
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();

    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    for text in ["apple pie", "cherry tart", "date cake"] {
        table.execute_upsert(batch(&[(1, text)])).await.unwrap();
        assert!(catch_up_text_index(&client, table_name).await > 0);
    }
    // Three worker catch-ups build three deltas: the latest split is 1/3 of
    // the shard's documents.
    assert_eq!(split_count(table_name), 3, "expected three delta splits");

    // The fourth write plus maintenance pushes stale/fresh over
    // max_delta_ratio=1.0 and the shard is rebuilt from every active file;
    // `delete_term` keeps only the newest version of the row.
    table
        .execute_upsert(batch(&[(1, "elderberry pie")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("text index commit");
    assert_eq!(
        view.segments.len(),
        1,
        "drifted shard must compact into one split"
    );
    assert_eq!(
        view.segments[0].num_docs, 1,
        "only the newest row version may survive the rebuild"
    );
    assert!(
        view.segments[0].clean_chain,
        "a full non-CDC rebuild with no overlapping rows must establish the clean-chain proof"
    );
    assert!(
        view.generation >= 2,
        "compaction publishes a new generation"
    );
    // The three old splits stay on disk during the GC grace period.
    assert_eq!(split_count(table_name), 4);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    for stale in ["apple", "cherry", "date"] {
        let sql =
            format!("select id from {base} where text_match(body, '{stale}') limit 10");
        assert!(
            query_ids(&ctx, &sql).await.is_empty(),
            "superseded text '{stale}' must not match after compaction"
        );
    }
    let sql =
        format!("select id from {base} where text_match(body, 'elderberry') limit 10");
    assert_eq!(query_ids(&ctx, &sql).await, vec![1]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_cdc_empty_text_update_publishes_coverage_split_and_catches_up() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_non_cdc_empty_pending";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[
            (1, "apple one"),
            (2, "banana two"),
            (3, "uniqueemerald three"),
            (4, "date four"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);

    // Updating a row to empty text produces no document, but the delta still
    // records the complete file coverage in an empty split.  Without that
    // split the target would stay pending forever and retry with backoff.
    table.execute_upsert(batch(&[(3, "")])).await.unwrap();
    assert!(
        catch_up_text_index(&client, table_name).await > 0,
        "an empty-text-only delta must publish a coverage-only split"
    );
    assert_eq!(
        split_count(table_name),
        2,
        "the coverage-only split makes the empty delta complete"
    );
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 2);
    assert!(
        view.mutation_head.is_some() && view.mutation_records > 0,
        "the empty delta must still record its superseded key in the mutation chain"
    );
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partition = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap()
        .remove(0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition.partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.is_caught_up() && health.pending_shards == 0,
        "a coverage-only empty split must satisfy the health gate: {health:?}"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let match_ids = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') order by id limit 20"
        )
    };
    let exact_match_ids = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 20"
        )
    };
    for term in ["uniqueemerald", "apple", "banana", "date"] {
        assert_eq!(
            query_ids(&ctx, &match_ids(term)).await,
            query_ids(&ctx, &exact_match_ids(term)).await,
            "coverage-only empty split must still hide superseded rows for '{term}'"
        );
    }
    assert!(
        query_ids(&ctx, &match_ids("uniqueemerald"))
            .await
            .is_empty(),
        "the emptied row must not match its old body"
    );

    // A later non-empty write catches up both pending files.  The mutation
    // chain covers the empty-text key as well as the new row, so the old base
    // document stays hidden and the shard becomes index-only again.
    table
        .execute_upsert(batch(&[(5, "uniqueemerald five")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 3);
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 3);
    let active = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(
        view.mutation_head.is_some() && view.mutation_records > 0,
        "catching up a pending empty-text update must publish mutation keys"
    );
    assert!(
        lakesoul_text::text_mutation_incremental_ready(
            &view.segments,
            &active,
            None,
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "the mutation chain must cover the base and both pending data files"
    );
    let ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let exact_ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    for term in ["uniqueemerald", "apple", "banana"] {
        assert_eq!(
            query_ids_in_order(&ctx, &ordered(term)).await,
            query_ids_in_order(&ctx, &exact_ordered(term)).await,
            "mutation-backed catch-up must rank exactly for '{term}'"
        );
    }
    assert_eq!(
        query_ids(&ctx, &match_ids("uniqueemerald")).await,
        vec![5],
        "only the new non-empty row remains for the emptied term"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_cdc_mutation_prefix_empty_text_delta_stays_query_ready() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_non_cdc_mutation_empty_tail";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[
            (1, "apple one"),
            (2, "banana two"),
            (3, "uniqueemerald three"),
            (4, "date four"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    // Build a mutation-backed prefix: overlap the clean base with two updates
    // and one insert.
    table
        .execute_upsert(batch(&[
            (1, "apple one revised"),
            (2, "banana two revised"),
            (5, "elder five"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 2);
    assert!(view.mutation_head.is_some() && view.mutation_records > 0);

    // An empty-text-only update publishes a coverage-only empty split plus
    // mutation keys, so the target catches up instead of leaving the active
    // file pending forever.
    table.execute_upsert(batch(&[(3, "")])).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(
        split_count(table_name),
        3,
        "the empty update must publish a coverage-only split"
    );
    let updated = latest_text_commit(&client, table_name).await;
    assert_eq!(updated.segments.len(), 3);
    assert_eq!(updated.segments[2].num_docs, 0);
    assert!(updated.mutation_records > view.mutation_records);
    let active = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let pending = lakesoul_common::index::pending_shard_files(&active, &updated.segments);
    assert!(
        pending.is_empty(),
        "the coverage-only empty split must cover every active file"
    );
    assert!(
        lakesoul_text::text_mutation_incremental_ready(
            &updated.segments,
            &active,
            None,
            updated.mutation_head.as_deref(),
            updated.mutation_records,
            updated.version,
        ),
        "the mutation-backed prefix must remain proven after the empty delta"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let match_ids = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') order by id limit 20"
        )
    };
    let exact_match_ids = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 20"
        )
    };
    for term in ["apple", "banana", "uniqueemerald", "date", "elder"] {
        assert_eq!(
            query_ids(&ctx, &match_ids(term)).await,
            query_ids(&ctx, &exact_match_ids(term)).await,
            "the empty-text delta over a mutation prefix must hide stale rows for '{term}'"
        );
    }
    assert_eq!(query_ids(&ctx, &match_ids("apple")).await, vec![1]);
    assert_eq!(query_ids(&ctx, &match_ids("banana")).await, vec![2]);
    assert_eq!(query_ids(&ctx, &match_ids("elder")).await, vec![5]);
    assert!(
        query_ids(&ctx, &match_ids("uniqueemerald"))
            .await
            .is_empty(),
        "the emptied row must not match its old body"
    );
    let ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let exact_ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    for term in ["apple", "banana", "elder"] {
        assert_eq!(
            query_ids_in_order(&ctx, &ordered(term)).await,
            query_ids_in_order(&ctx, &exact_ordered(term)).await,
            "mutation prefix ordering must match exact ranking for '{term}'"
        );
    }
    // Wide projections materialise full rows from the mutation-backed prefix
    // and the exact tail; stale base bodies must never leak into the result.
    let wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let exact_wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    for term in ["apple", "banana", "elder"] {
        assert_eq!(
            query_id_bodies(&ctx, &wide(term)).await,
            query_id_bodies(&ctx, &exact_wide(term)).await,
            "mutation prefix wide results must match exact rows for '{term}'"
        );
    }
    assert_eq!(
        query_id_bodies(&ctx, &wide("apple")).await,
        vec![(1, "apple one revised".to_string())],
        "the stale base body must be replaced by the latest body"
    );

    // A later non-empty write appends another delta and the chain still covers
    // every active file.
    table
        .execute_upsert(batch(&[(6, "newterm six")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let view = latest_text_commit(&client, table_name).await;
    let active = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert_eq!(view.segments.len(), 4);
    assert!(
        lakesoul_text::text_mutation_incremental_ready(
            &view.segments,
            &active,
            None,
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "catch-up must cover the base, mutation delta, empty coverage split, and new row"
    );
    assert_eq!(
        query_ids(&ctx, &match_ids("newterm")).await,
        vec![6],
        "the later non-empty write becomes visible after catch-up"
    );
    assert!(
        query_ids(&ctx, &match_ids("uniqueemerald"))
            .await
            .is_empty()
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_cdc_mutation_stale_ratio_compacts_without_doc_drift() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_non_cdc_stale_compaction";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, String)> = (1u64..=20)
        .map(|id| (id, format!("oldterm row{id}")))
        .collect();
    let base_refs: Vec<(u64, &str)> = base_rows
        .iter()
        .map(|(id, text)| (*id, text.as_str()))
        .collect();
    table.execute_upsert(batch(&base_refs)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);

    // Round 1 clears ten base rows and adds one new document.  Delta documents
    // are only 1/20 of the base, so the document drift ratio is far below the
    // default 1.0 threshold; the mutation stale-key ratio is 11/21.
    let mut first: Vec<(u64, String)> =
        (1u64..=10).map(|id| (id, String::new())).collect();
    first.push((100, "newterm alpha".to_string()));
    let first_refs: Vec<(u64, &str)> = first
        .iter()
        .map(|(id, text)| (*id, text.as_str()))
        .collect();
    table.execute_upsert(batch(&first_refs)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(
        split_count(table_name),
        2,
        "first delta must append one split"
    );
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 2);
    assert!(
        view.mutation_head.is_some() && view.mutation_records > 0,
        "the overlapping delta must publish a mutation chain"
    );

    // Round 2 clears the remaining ten base rows and adds one new document.
    // The mutation chain now has 22 distinct keys for 22 live documents, but
    // the crossing write itself only sees the pre-commit 11/21 ratio.  The
    // next write sees stale-key consolidation while delta docs are only 2/20
    // of the base, so the rebuild is driven by stale keys rather than drift.
    let mut second: Vec<(u64, String)> =
        (11u64..=20).map(|id| (id, String::new())).collect();
    second.push((101, "newterm beta".to_string()));
    let second_refs: Vec<(u64, &str)> = second
        .iter()
        .map(|(id, text)| (*id, text.as_str()))
        .collect();
    table.execute_upsert(batch(&second_refs)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    // The delta build compares the pre-commit chain against the pre-commit
    // live corpus, so the crossing write itself appends a delta.  A covered,
    // query-ready shard is not reported pending; the next write sees the stale
    // ratio of 22/22 and compacts before appending.
    assert_eq!(
        catch_up_text_index(&client, table_name).await,
        0,
        "a covered shard stays caught up until the next write triggers compaction"
    );
    table
        .execute_upsert(batch(&[
            (100, "newterm alpha revised"),
            (102, "newterm gamma"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("text index commit");
    assert_eq!(
        view.segments.len(),
        1,
        "stale mutation keys must consolidate a non-CDC shard even when delta docs are few"
    );
    assert_eq!(
        view.segments[0].num_docs, 3,
        "the rebuild drops the twenty emptied rows and keeps all three new documents"
    );
    assert!(
        view.segments[0].clean_chain,
        "a full rebuild with no overlapping rows establishes a clean chain"
    );
    assert!(
        view.mutation_head.is_none() && view.mutation_records == 0,
        "compaction must clear the mutation chain"
    );
    assert!(
        view.generation >= 2,
        "stale-key compaction publishes a new generation"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    assert!(
        query_ids(
            &ctx,
            &format!("select id from {base} where text_match(body, 'oldterm') order by id limit 50")
        )
        .await
        .is_empty(),
        "compaction must remove all superseded oldterm documents"
    );
    let ordered = format!(
        "select id from {base} where text_match(body, 'newterm') \
         order by text_score(body, 'newterm') desc limit 10"
    );
    let exact_ordered = format!(
        "select id from {base} where text_match(body, 'newterm') and id >= 1 \
         order by text_score(body, 'newterm') desc limit 10"
    );
    assert_eq!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'newterm') order by id limit 10"
            )
        )
        .await,
        vec![100, 101, 102],
        "all three new documents survive compaction"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered).await,
        query_ids_in_order(&ctx, &exact_ordered).await,
        "post-compaction ordering must match the exact live ranking"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_text_search_orders_by_bm25() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_sql_order";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // A single shard so all documents share one BM25 statistics set even
    // when maintenance leaves several splits in the shard.
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[
            (1, "apple apple apple"),
            (2, "apple apple banana"),
            (3, "apple banana banana"),
            (4, "banana banana banana"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");

    // Equal-length documents, higher term frequency must rank first; the
    // scan returns the global top-k across buckets.
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 2"
    );
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {sql}")).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec"),
        "plan must use the text-index exec:\n{explain}"
    );
    assert!(
        explain.contains("order_by=true"),
        "plan must mark the relevance order:\n{explain}"
    );
    assert!(
        !explain.contains("FilterExec: text_match"),
        "ordered exact text_match is verified by the scan; re-filtering above it \
         would use the default analyzer and truncate before matching:\n{explain}"
    );
    let df = ctx.sql(&sql).await.unwrap();
    assert_eq!(
        df.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec!["id"],
        "the text scan must honour the SQL projection"
    );
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![1, 2]);

    let projected = format!(
        "select id, body from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 2"
    );
    let df = ctx.sql(&projected).await.unwrap();
    assert_eq!(
        df.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        vec!["id", "body"]
    );
    let batches = df.collect().await.unwrap();
    let rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 2);

    let sql = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 3"
    );
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![1, 2, 3]);

    // The updated row no longer contains the term: verification drops its
    // stale candidate, and the remaining rows keep their relevance order.
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "banana banana banana")]))
        .await
        .unwrap();
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 3"
    );
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![2, 3]);

    // Equal BM25 scores are ordered by primary key ascending so the global
    // top-k is deterministic (and matches the Python ordered scan). Rows 5 and
    // 6 land in a new delta split, but all splits of this shard are scored
    // against the same global statistics: rows 2, 5, and 6 tie with term
    // frequency 2, so the tie resolves as 2, 5, 6 before row 3.
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[
            (5, "apple apple banana"),
            (6, "apple apple banana"),
        ]))
        .await
        .unwrap();
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 5"
    );
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![2, 5, 6, 3]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_text_match_uses_table_tokenizer() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_sql_tokenizer";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let mut configs = text_configs();
    configs[0].params.tokenizer = "en_stem".to_string();
    configs[0].params.with_positions = false;
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(client.clone(), table_name, builder.build(), &configs)
        .await
        .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[
            (1, "running fast"),
            (2, "runs fast"),
            (3, "banana"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");

    // A normal predicate must use the table's `en_stem` analyzer, not the
    // UDF's default tokenizer: both "running" and "runs" stem to "run".
    let sql = format!("select id from {base} where text_match(body, 'runs') order by id");
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![1, 2]);

    // The ordered index path must apply the same analyzer in its exact
    // verification, and must not re-check the predicate above the scan.
    let sql = format!(
        "select id from {base} where text_match(body, 'runs') \
         order by text_score(body, 'runs') desc limit 10"
    );
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {sql}")).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec"),
        "plan must use the text-index exec:\n{explain}"
    );
    assert!(
        !explain.contains("FilterExec: text_match"),
        "ordered exact text_match must be verified only in the scan:\n{explain}"
    );
    let mut ids = query_ids_in_order(&ctx, &sql).await;
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_create_table_declares_text_index_via_option() {
    // The `text_index_columns` OPTIONS entry of `CREATE EXTERNAL TABLE` must
    // be validated at creation and stored as a table property (so writes
    // auto-build the index), mirroring `vector_index_columns`.
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_sql_create_opt";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let text_option =
        serde_json::json!([{"column": "body", "tokenizer": "jieba"}]).to_string();
    let location = std::env::current_dir()
        .unwrap()
        .join("default")
        .join(table_name)
        .display()
        .to_string();
    let create_sql = format!(
        "CREATE EXTERNAL TABLE \"lakesoul\".default.{table_name} (
            id BIGINT NOT NULL PRIMARY KEY,
            body STRING
         ) STORED AS LAKESOUL \
         LOCATION '{location}' \
         OPTIONS ('text_index_columns' '{text_option}', 'hashBucketNum' '4')"
    );
    ctx.sql(&create_sql).await.unwrap().collect().await.unwrap();

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table must exist");
    let configs =
        crate::text_index::parse_text_index_from_table_properties(&table_info.properties)
            .unwrap();
    assert_eq!(configs.len(), 1);
    assert_eq!(configs[0].column, "body");

    // An unusable declaration is rejected before any metadata is created.
    let table_name2 = "text_search_sql_create_badopt";
    let _ = client.drop_table(table_name2, "default").await;
    clean_table_dir(table_name2);
    let bad_sql = format!(
        "CREATE EXTERNAL TABLE \"lakesoul\".default.{table_name2} (
            id BIGINT NOT NULL PRIMARY KEY,
            body STRING
         ) STORED AS LAKESOUL \
         LOCATION 'default/{table_name2}' \
         OPTIONS ('text_index_columns' 'not-json')"
    );
    let err = ctx.sql(&bad_sql).await.unwrap_err();
    assert!(
        err.to_string().contains("invalid text_index_columns"),
        "expected an option validation error, got: {err}"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
    let _ = client.drop_table(table_name2, "default").await;
    clean_table_dir(table_name2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_match_works_without_an_index() {
    // A table without `text_index_columns`: the exact UDF still works, just
    // over a full scan.
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_sql_plain";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    crate::tests::create_table(client.clone(), table_name, builder.build())
        .await
        .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 0, "no index should be built");

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let sql = format!(
        "select id from \"lakesoul\".default.{table_name} \
         where text_match(body, 'apple') limit 10"
    );
    assert_eq!(query_ids(&ctx, &sql).await, vec![1]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_table_builds_pending_shards_out_of_band() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_deferred";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();

    // A deferred write commits data only; the index stays untouched.
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        0,
        "deferred write must not build the text index before the worker runs"
    );

    // The out-of-band builder picks up exactly the pending files, once.
    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(built > 0, "pending shard was not built");
    assert!(split_count(table_name) > 0, "text index split missing");

    let again = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert_eq!(again, 0, "a covered shard must not be built again");

    // The rows are searchable through SQL after the out-of-band build.
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let sql = format!(
        "select id from \"lakesoul\".default.{table_name} \
         where text_match(body, 'apple') limit 10"
    );
    assert_eq!(query_ids(&ctx, &sql).await, vec![1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_target_build_is_scoped_to_column_and_partition() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_deferred_target";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("2");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        0,
        "deferred write must not build the text index before the worker runs"
    );

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .unwrap();
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();

    // Unknown columns and partitions are no-ops for this target.
    for (column, partition) in [
        ("title".to_string(), partition_desc.clone()),
        ("body".to_string(), "missing-partition".to_string()),
    ] {
        let built =
            crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
                client.clone(),
                table_info.clone(),
                Default::default(),
                column,
                partition,
            )
            .await
            .unwrap();
        assert_eq!(built, 0);
    }

    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0, "targeted build must catch up the pending shard");
    assert!(split_count(table_name) > 0, "text index split missing");

    let again =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert_eq!(again, 0, "a covered target must not be built again");

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let sql = format!(
        "select id from \"lakesoul\".default.{table_name} \
         where text_match(body, 'apple') limit 10"
    );
    assert_eq!(query_ids(&ctx, &sql).await, vec![1]);
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_target_health_tracks_coverage_and_analyzer_changes() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_target_health";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    // Before the first commit there is no partition and no active shard, so
    // there is nothing a target could need to cover.
    let empty = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        "",
    )
    .await
    .unwrap();
    assert!(
        empty.is_caught_up(),
        "empty target must be healthy: {empty:?}"
    );
    assert_eq!(empty.active_shards, 0);
    assert!(!empty.partition_present);

    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        !health.is_caught_up() && health.active_shards == 1 && health.pending_shards == 1,
        "an unbuilt shard must be reported pending: {health:?}"
    );

    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.is_caught_up() && health.pending_shards == 0,
        "a completed build must satisfy the health gate: {health:?}"
    );

    // A new data version without a matching catch-up reopens the target.
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(3, "apple tart")]))
        .await
        .unwrap();
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        !health.is_caught_up() && health.pending_shards == 1,
        "new active files must fail the health gate until caught up: {health:?}"
    );
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.is_caught_up(),
        "catch-up must close the health gap: {health:?}"
    );

    // An analyzer change needs a full rebuild even when the file set is
    // unchanged; the health gate sees the header mismatch as pending work.
    let mut new_configs = text_configs();
    new_configs[0].params.tokenizer = "default".to_string();
    let mut properties: serde_json::Value =
        serde_json::from_str(&table_info.properties).unwrap();
    properties["text_index_columns"] = serde_json::Value::String(
        crate::text_index::text_index_columns_to_json(&new_configs),
    );
    client
        .update_table_properties(&table_info.table_id, &properties.to_string())
        .await
        .unwrap();
    let changed_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("changed table info");
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &changed_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        !health.is_caught_up() && health.pending_shards == 1,
        "an analyzer mismatch must be reported pending by the health gate: {health:?}"
    );
    let rebuilt =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            changed_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(rebuilt > 0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &changed_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.is_caught_up(),
        "the analyzer rebuild must satisfy the health gate: {health:?}"
    );

    let unknown_column = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &changed_info,
        "missing",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        !unknown_column.configured && !unknown_column.is_caught_up(),
        "a removed target must not be reported caught up: {unknown_column:?}"
    );
    let unknown_partition = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &changed_info,
        "body",
        "no-such-partition",
    )
    .await
    .unwrap();
    assert!(
        unknown_partition.configured
            && unknown_partition.partition_expected
            && !unknown_partition.partition_present
            && !unknown_partition.is_caught_up(),
        "a removed concrete partition must not be reported caught up: {unknown_partition:?}"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_target_health_requires_cdc_exact_cover() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_target_health_cdc";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
        ]))
        .await
        .unwrap();

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        !health.is_caught_up() && health.pending_shards == 1,
        "CDC target is pending until covered by a CDC proof: {health:?}"
    );
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.is_caught_up(),
        "CDC build must prove the current active files: {health:?}"
    );

    // Additional CDC versions are not covered until maintenance appends an
    // incremental delta (or consolidates a snapshot), and only then does the
    // health gate pass.
    table
        .execute_upsert(cdc_batch(&[(1, "cherry tart", "update")]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_batch(&[(2, "banana bread", "delete")]))
        .await
        .unwrap();
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        !health.is_caught_up(),
        "new CDC files must fail the health gate: {health:?}"
    );
    let rebuilt =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(rebuilt > 0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.is_caught_up(),
        "caught-up CDC proof must satisfy the health gate: {health:?}"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_unbuilt_target_filter_query_falls_back_to_exact_scan() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_unbuilt_fallback";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // Several hash buckets: every bucket has data files but no index commit.
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[
            (1, "apple pie"),
            (2, "apple tart"),
            (3, "banana"),
            (4, "apple"),
            (5, "cherry apple"),
            (6, "banana bread"),
        ]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        0,
        "deferred write must not build the text index"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();

    // Before the first build there is no index to inject candidates from.
    // An unordered filter query must scan the rows exactly instead of
    // producing an empty result.
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') order by id limit 10"
    );
    assert_eq!(query_ids(&ctx, &sql).await, vec![1, 2, 4, 5]);
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') and id > 3 \
         order by id limit 10"
    );
    assert_eq!(
        query_ids(&ctx, &sql).await,
        vec![4, 5],
        "residual predicates must run before LIMIT on the fallback scan"
    );

    // A score-ordered query must still return the exact global ranking before
    // the first build.  With no index it falls back to scoring all visible
    // rows, and residual filters still run before LIMIT.
    let ordered = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered).await,
        vec![4, 1, 2, 5],
        "unbuilt index score queries must fall back to exact global scoring"
    );
    let top_one = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 1"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &top_one).await,
        vec![4],
        "the exact fallback must still honour a LIMIT without residual filters"
    );
    let no_match = format!(
        "select id from {base} where text_match(body, 'zzz') \
         order by text_score(body, 'zzz') desc limit 10"
    );
    assert!(
        query_ids_in_order(&ctx, &no_match).await.is_empty(),
        "an exact score fallback with no matching rows must return an empty result"
    );
    let strict = format!(
        "select id from {base} where text_match(body, 'apple') and id > 3 \
         order by text_score(body, 'apple') desc limit 1"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &strict).await,
        vec![4],
        "residual predicates must run before LIMIT on the exact score fallback"
    );
    let scored = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') order by score desc limit 2"
    );
    let rows = query_id_scores(&ctx, &scored).await;
    assert_eq!(
        rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![4, 1],
        "score projection must follow the exact fallback ranking"
    );
    assert!(
        rows.iter()
            .all(|(_, score)| score.is_finite() && *score > 0.0),
        "exact fallback must project real BM25 scores: {rows:?}"
    );
    let strict_scored = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') and id > 3 \
         order by score desc limit 1"
    );
    let rows = query_id_scores(&ctx, &strict_scored).await;
    assert_eq!(
        rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![4],
        "residual predicates must run before LIMIT with score projection too"
    );
    assert!(rows[0].1.is_finite() && rows[0].1 > 0.0);

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0, "deferred build must create the index");
    assert_eq!(
        query_ids_in_order(&ctx, &ordered).await,
        vec![4, 1, 2, 5],
        "after the build the ordered query must use the index and rank globally"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &strict).await,
        vec![4],
        "an indexed residual-filter query must apply LIMIT after filtering"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &top_one).await,
        vec![4],
        "an indexed ordered query must still honour LIMIT"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_index_residual_predicates_read_exact_rows_before_limit() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_residual_budget";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(tagged_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();

    // Rows 1..=119 outrank row 120 (two "apple" tokens vs one), so the row
    // matching the residual predicate sits beyond the index candidate budget
    // (max(top_k * 10, 100) for LIMIT 1).
    let rows: Vec<(u64, String, &str)> = (1..=120)
        .map(|id| {
            (
                id,
                if id == 120 {
                    "apple".to_string()
                } else {
                    "apple apple".to_string()
                },
                if id == 120 { "target" } else { "other" },
            )
        })
        .collect();
    let batch_rows: Vec<(u64, &str, &str)> = rows
        .iter()
        .map(|(id, body, tag)| (*id, body.as_str(), *tag))
        .collect();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(tagged_batch(&batch_rows))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert!(
        split_count(table_name) > 0,
        "maintenance did not build the text index"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");

    // The residual predicate is not a primary-key predicate, so it stays in
    // the plan's FilterExec.  The scan must not truncate to the index top-k
    // before that filter runs.
    let non_pk_ordered = format!(
        "select id from {base} where text_match(body, 'apple') and tag = 'target' \
         order by text_score(body, 'apple') desc limit 1"
    );
    eprintln!(
        "EXPLAIN_RESIDUAL:\n{}",
        explain_plan(&ctx, &format!("EXPLAIN VERBOSE {non_pk_ordered}")).await
    );
    assert_eq!(
        query_ids_in_order(&ctx, &non_pk_ordered).await,
        vec![120],
        "a non-PK residual filter must see matching rows beyond the candidate budget"
    );
    let non_pk_filter = format!(
        "select id from {base} where text_match(body, 'apple') and tag = 'target' \
         limit 1"
    );
    assert_eq!(
        query_ids(&ctx, &non_pk_filter).await,
        vec![120],
        "a filter-only residual query must see rows beyond the candidate budget"
    );
    let non_pk_scored = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') and tag = 'target' \
         order by score desc limit 1"
    );
    let scored = query_id_scores(&ctx, &non_pk_scored).await;
    assert_eq!(scored.len(), 1);
    assert_eq!(scored[0].0, 120);
    assert!(scored[0].1.is_finite() && scored[0].1 > 0.0);

    // Primary-key residual predicates may reach TableScan.filters as pushed
    // filters; they must trigger the same exact-row path.
    let pk_ordered = format!(
        "select id from {base} where text_match(body, 'apple') and id = 120 \
         order by text_score(body, 'apple') desc limit 1"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &pk_ordered).await,
        vec![120],
        "a pushed primary-key residual filter must see rows beyond the candidate budget"
    );

    // Without residual predicates the query still returns the index top-k;
    // ties break by primary key ascending.  Verify the setup really places row
    // 120 strictly behind the other 119 rows so the candidate budget would
    // have hidden it.
    let plain = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 1"
    );
    assert_eq!(query_ids_in_order(&ctx, &plain).await, vec![1]);
    eprintln!(
        "EXPLAIN_PLAIN:\n{}",
        explain_plan(&ctx, &format!("EXPLAIN VERBOSE {plain}")).await
    );
    let plain_scored = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') order by score desc limit 1"
    );
    let top = query_id_scores(&ctx, &plain_scored).await;
    assert_eq!(top.len(), 1);
    assert_eq!(top[0].0, 1);
    assert!(
        top[0].1 > scored[0].1,
        "row 120 ({}) must rank behind the high-scoring 119 rows ({})",
        scored[0].1,
        top[0].1
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_unbuilt_cdc_filter_query_falls_back_to_exact_scan() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_unbuilt_cdc";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        0,
        "deferred CDC write builds no index"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    // A CDC table's first-build fallback must still go through the CDC-aware
    // merge-on-read path: tombstones and old versions must not match.
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') order by id limit 10"
    );
    assert_eq!(query_ids(&ctx, &sql).await, vec![1]);
    let ordered_apple = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered_apple).await,
        vec![1],
        "unbuilt CDC index score queries must score exact visible rows"
    );
    table
        .execute_upsert(cdc_batch(&[(1, "cherry tart", "update")]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_batch(&[(2, "banana bread", "delete")]))
        .await
        .unwrap();
    let apple = format!("select id from {base} where text_match(body, 'apple') limit 10");
    assert!(
        query_ids(&ctx, &apple).await.is_empty(),
        "CDC fallback must hide the superseded old version"
    );
    let cherry =
        format!("select id from {base} where text_match(body, 'cherry') limit 10");
    assert_eq!(query_ids(&ctx, &cherry).await, vec![1]);
    let banana =
        format!("select id from {base} where text_match(body, 'banana') limit 10");
    assert!(
        query_ids(&ctx, &banana).await.is_empty(),
        "CDC fallback must hide a deleted row"
    );
    let ordered_cherry = format!(
        "select id from {base} where text_match(body, 'cherry') \
         order by text_score(body, 'cherry') desc limit 10"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered_cherry).await,
        vec![1],
        "CDC exact score fallback must include the visible updated row"
    );
    let ordered_banana = format!(
        "select id from {base} where text_match(body, 'banana') \
         order by text_score(body, 'banana') desc limit 10"
    );
    assert!(
        query_ids_in_order(&ctx, &ordered_banana).await.is_empty(),
        "CDC exact score fallback must not score the deleted row"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_unbuilt_partitioned_filter_query_materializes_partitions() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_unbuilt_partitioned";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_partitioned_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_range_partitions(vec!["dt".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(cdc_partitioned_batch(&[
            (1, "apple pie", "insert", "2026-01-01"),
            (2, "banana bread", "insert", "2026-01-01"),
            (3, "apple tart", "insert", "2026-01-02"),
            (4, "cherry cake", "insert", "2026-01-02"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 0, "deferred write builds no index");

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    // The fallback scan must still materialise partition columns so the exact
    // predicate above the scan can evaluate `dt`.
    let sql = format!(
        "select id, dt from {base} where dt = '2026-01-02' and \
         text_match(body, 'apple') order by id limit 10"
    );
    assert_eq!(
        query_ids_and_partitions(&ctx, &sql).await,
        vec![(3, "2026-01-02".to_string())]
    );
    let sql = format!(
        "select id, dt from {base} where text_match(body, 'apple') \
         order by id limit 10"
    );
    assert_eq!(
        query_ids_and_partitions(&ctx, &sql).await,
        vec![(1, "2026-01-01".to_string()), (3, "2026-01-02".to_string())]
    );
    // Score-ordered fallback on a partitioned table must keep the materialised
    // partition column in its projected output and rank across partitions.
    let ordered = format!(
        "select id, dt from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    assert_eq!(
        query_ids_and_partitions(&ctx, &ordered).await,
        vec![(1, "2026-01-01".to_string()), (3, "2026-01-02".to_string())]
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partially_built_buckets_score_query_falls_back_to_exact_scan() {
    use std::collections::BTreeSet;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_partial_buckets";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table.execute_upsert(batch(&[(1, "apple")])).await.unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0);
    assert_eq!(
        split_count(table_name),
        1,
        "only the initial bucket has an index commit"
    );

    // Deferred writes add rows in other buckets without building their
    // indexes.  Stop as soon as the active files show a second bucket, so the
    // test deterministically creates a mixed indexed/unindexed table.
    let mut inserted = vec![1u64];
    let mut next_id = 2u64;
    loop {
        table
            .execute_upsert(batch(&[(next_id, "apple")]))
            .await
            .unwrap();
        inserted.push(next_id);
        let files = client
            .get_data_files_by_table_name(table_name, "default")
            .await
            .unwrap();
        let buckets: BTreeSet<u32> = files
            .iter()
            .filter_map(|path| lakesoul_io::helpers::extract_hash_bucket_id(path))
            .collect();
        if buckets.len() > 1 {
            break;
        }
        next_id += 1;
        assert!(next_id < 64, "expected rows to spread across hash buckets");
    }
    assert_eq!(
        split_count(table_name),
        1,
        "new buckets must remain unindexed in deferred mode"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 100"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered).await,
        inserted,
        "a score query with one usable and one missing bucket must score all rows exactly"
    );

    // Once every bucket is built, the indexed path must agree with the exact
    // fallback ranking.
    let rebuilt =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert!(rebuilt > 0);
    assert_eq!(
        query_ids_in_order(&ctx, &ordered).await,
        inserted,
        "the fully indexed path must match the mixed-bucket exact fallback"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_behind_tail_query_falls_back_to_exact_visible_rows() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_readiness";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0);
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let filter_apple = format!(
        "select id from {base} where text_match(body, 'apple') order by id limit 10"
    );
    let ordered_apple = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    assert_eq!(query_ids(&ctx, &filter_apple).await, vec![1]);
    assert_eq!(query_ids_in_order(&ctx, &ordered_apple).await, vec![1]);

    // Deferred append: the covered index cannot see row 3, so both paths must
    // fall back to exact visible rows until maintenance catches up.
    table
        .execute_upsert(batch(&[(3, "apple tart")]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        1,
        "deferred append must not build a delta index"
    );
    assert_eq!(query_ids(&ctx, &filter_apple).await, vec![1, 3]);
    assert_eq!(
        query_ids_in_order(&ctx, &ordered_apple).await,
        vec![1, 3],
        "a stale index must not hide a newly appended matching row"
    );

    // Deferred update: row 2 becomes a match only in the uncovered tail.  A
    // stale index would miss it even after candidate verification.
    table
        .execute_upsert(batch(&[(2, "apple cake")]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);
    assert_eq!(query_ids(&ctx, &filter_apple).await, vec![1, 2, 3]);
    assert_eq!(
        query_ids_in_order(&ctx, &ordered_apple).await,
        vec![1, 2, 3],
        "a stale index must not hide an updated row that started matching"
    );

    let strict = format!(
        "select id from {base} where text_match(body, 'apple') and id > 1 \
         order by text_score(body, 'apple') desc limit 10"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &strict).await,
        vec![2, 3],
        "residual filters must run on the exact tail fallback"
    );
    let phrase = format!(
        r#"select id from {base} where text_match(body, '"apple cake"')
         order by text_score(body, '"apple cake"') desc limit 10"#
    );
    assert_eq!(
        query_ids_in_order(&ctx, &phrase).await,
        vec![2],
        "explicit syntax must use the exact tail fallback as well"
    );
    let phrase_filter = format!(
        r#"select id from {base} where text_match(body, '"apple cake"') limit 10"#
    );
    assert_eq!(query_ids(&ctx, &phrase_filter).await, vec![2]);

    // Once maintenance catches up, the indexed path must agree with the exact
    // fallback results observed above.
    let rebuilt =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert!(rebuilt > 0);
    assert_eq!(query_ids(&ctx, &filter_apple).await, vec![1, 2, 3]);
    assert_eq!(
        query_ids_in_order(&ctx, &ordered_apple).await,
        vec![1, 2, 3]
    );
    assert_eq!(query_ids_in_order(&ctx, &strict).await, vec![2, 3]);
    assert_eq!(query_ids_in_order(&ctx, &phrase).await, vec![2]);
    assert_eq!(query_ids(&ctx, &phrase_filter).await, vec![2]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_index_behind_tail_falls_back_to_exact_visible_rows() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_readiness_cdc";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0);
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let filter = |term: &'static str| {
        format!("select id from {base} where text_match(body, '{term}') limit 10")
    };
    let ordered = |term: &'static str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let apple_filter = filter("apple");
    let apple_ordered = ordered("apple");
    assert_eq!(query_ids(&ctx, &apple_filter).await, vec![1]);
    assert_eq!(query_ids_in_order(&ctx, &apple_ordered).await, vec![1]);

    // CDC tail: update an old match into a different term, insert a new
    // match, and delete a row.  None of these are covered by the base index.
    table
        .execute_upsert(cdc_batch(&[(1, "cherry tart", "update")]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_batch(&[(3, "apple crisp", "insert")]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_batch(&[(2, "banana bread", "delete")]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        1,
        "deferred CDC tail must not update the index"
    );
    assert_eq!(
        query_ids(&ctx, &apple_filter).await,
        vec![3],
        "CDC tail fallback must hide the updated old match and include the new row"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &apple_ordered).await,
        vec![3],
        "CDC score fallback must expose only the visible new match"
    );
    let cherry_filter = filter("cherry");
    let cherry_ordered = ordered("cherry");
    assert_eq!(
        query_ids(&ctx, &cherry_filter).await,
        vec![1],
        "CDC tail fallback must include a row updated to a new matching term"
    );
    assert_eq!(query_ids_in_order(&ctx, &cherry_ordered).await, vec![1]);
    let banana_filter = filter("banana");
    let banana_ordered = ordered("banana");
    assert!(query_ids(&ctx, &banana_filter).await.is_empty());
    assert!(query_ids_in_order(&ctx, &banana_ordered).await.is_empty());

    let rebuilt =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert!(rebuilt > 0);
    assert_eq!(query_ids(&ctx, &apple_filter).await, vec![3]);
    assert_eq!(query_ids_in_order(&ctx, &apple_ordered).await, vec![3]);
    assert_eq!(query_ids(&ctx, &cherry_filter).await, vec![1]);
    assert_eq!(query_ids_in_order(&ctx, &cherry_ordered).await, vec![1]);
    assert!(query_ids(&ctx, &banana_filter).await.is_empty());
    assert!(query_ids_in_order(&ctx, &banana_ordered).await.is_empty());

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_tail_ordered_hybrid_hides_tombstones_and_empty_tail() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_tail_hybrid";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
            (3, "apple juice", "insert"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap()
            > 0
    );
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let wide_ordered = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_exact = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };

    // CDC tail: update an indexed match to another term, insert a new match,
    // delete an indexed row (tombstone only, absent from the visible scan), and
    // empty the text of another indexed row.  The prefix index still contains
    // all three original documents.
    table
        .execute_upsert(cdc_batch(&[
            (1, "cherry tart", "update"),
            (4, "apple crumble", "insert"),
            (2, "banana bread", "delete"),
            (3, "", "update"),
        ]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        1,
        "deferred CDC tail must not add an index split"
    );
    for term in ["apple", "cherry", "banana", "bread", "tart", "crumble"] {
        assert_eq!(
            query_ids(&ctx, &ordered(term, 10)).await,
            query_ids(&ctx, &exact_ordered(term, 10)).await,
            "CDC tail ordered hybrid must match exact current rows for '{term}'"
        );
    }
    assert_eq!(
        query_ids(&ctx, &ordered("apple", 10)).await,
        vec![4],
        "update/delete/empty-text tombstones must hide every stale prefix match"
    );
    assert_eq!(
        query_ids(&ctx, &ordered("cherry", 10)).await,
        vec![1],
        "the tail update's new body must be returned"
    );
    assert!(
        query_ids(&ctx, &ordered("banana", 10)).await.is_empty(),
        "the deleted prefix row must stay hidden"
    );
    for term in ["apple", "cherry"] {
        assert_eq!(
            query_id_bodies(&ctx, &wide_ordered(term)).await,
            query_id_bodies(&ctx, &wide_exact(term)).await,
            "CDC tail wide ordered hybrid must expose current bodies for '{term}'"
        );
    }
    assert_eq!(
        query_id_bodies(&ctx, &wide_ordered("apple")).await,
        vec![(4, "apple crumble".to_string())],
        "CDC tail wide hybrid must return the current body for key 4"
    );

    // Delete every remaining visible row.  The visible tail is now empty, but
    // the raw delete tombstones must still exclude all prefix matches.
    table
        .execute_upsert(cdc_batch(&[
            (1, "cherry tart", "delete"),
            (4, "apple crumble", "delete"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);
    for term in ["apple", "cherry", "tart", "crumb"] {
        assert!(
            query_ids(&ctx, &ordered(term, 10)).await.is_empty(),
            "all-delete CDC tail must hide prefix matches for '{term}'"
        );
        assert!(
            query_ids(&ctx, &exact_ordered(term, 10)).await.is_empty(),
            "exact current rows must be empty for '{term}'"
        );
    }
    assert!(
        query_id_bodies(&ctx, &wide_ordered("apple"))
            .await
            .is_empty(),
        "all-delete CDC tail must hide stale wide rows"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_two_op_tail_hybrid_tracks_current_change_column() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_two_op_tail";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // The current change column is `op2`, not `op`: the CDC delete marker is
    // only in `op2`, and the raw tail touched-set scan must clear the current
    // change column so it still recovers the tombstone key 1.
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_two_ops_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op2")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_two_ops_batch(&[
            (1, "apple pie", "insert", "insert"),
            (2, "banana bread", "insert", "insert"),
            (3, "apple juice", "insert", "insert"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap()
            > 0
    );
    assert_eq!(split_count(table_name), 1);

    // CDC tail under `op2`: delete key 1 (op2="delete", old body retained),
    // update key 2 to cherry, insert key 4 with apple; key 3 stays untouched.
    // Raw tail PKs are {1, 2, 4} while visible tail rows are only {2, 4}.
    table
        .execute_upsert(cdc_two_ops_batch(&[
            (1, "apple pie", "insert", "delete"),
            (2, "cherry tart", "insert", "update"),
            (4, "apple crumble", "insert", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let exact_ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_ordered = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_exact = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let scored = |term: &str| {
        format!(
            "select id, text_score(body, '{term}') as score from {base} \
             where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let scored_exact = |term: &str| {
        format!(
            "select id, text_score(body, '{term}') as score from {base} \
             where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };

    for term in ["apple", "cherry", "banana", "pie", "tart", "crumb"] {
        assert_eq!(
            query_ids(&ctx, &ordered(term)).await,
            query_ids(&ctx, &exact_ordered(term)).await,
            "two-op CDC tail ordered hybrid must match exact current rows for '{term}'"
        );
        assert_eq!(
            query_id_bodies(&ctx, &wide_ordered(term)).await,
            query_id_bodies(&ctx, &wide_exact(term)).await,
            "two-op CDC tail wide hybrid must match exact current bodies for '{term}'"
        );
        let hybrid_scores = query_id_scores(&ctx, &scored(term)).await;
        let exact_scores = query_id_scores(&ctx, &scored_exact(term)).await;
        assert_eq!(
            hybrid_scores.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            exact_scores.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            "two-op CDC tail exposed-score hybrid must match exact row order for '{term}'"
        );
        assert!(
            hybrid_scores.iter().all(|(_, score)| score.is_finite()),
            "two-op CDC tail score projection must be finite for '{term}'"
        );
    }
    assert_eq!(
        query_ids(&ctx, &ordered("apple")).await,
        vec![3, 4],
        "op2 delete of key 1 must hide its indexed prefix row; untouched key 3 and tail key 4 remain"
    );
    assert_eq!(
        query_ids(&ctx, &ordered("cherry")).await,
        vec![2],
        "the op2 update's new cherry body must be returned"
    );
    assert!(
        query_ids(&ctx, &ordered("banana")).await.is_empty(),
        "the op2 update must hide the old banana prefix row"
    );
    assert_eq!(
        query_id_bodies(&ctx, &wide_ordered("cherry")).await,
        vec![(2, "cherry tart".to_string())]
    );

    // A non-score ORDER BY query uses the exact scan (the candidate path is
    // score-ordered); the result must agree with the ordered hybrid.
    let filter = format!(
        "select id from {base} where text_match(body, 'apple') order by id limit 10"
    );
    assert_eq!(query_ids_in_order(&ctx, &filter).await, vec![3, 4]);

    // OFFSET on the CDC pending-tail hybrid must request OFFSET + LIMIT
    // candidates and return the same window as the exact fallback.
    let offset = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 1 offset 1"
    );
    let offset_exact = format!(
        "select id from {base} where text_match(body, 'apple') and id >= 1 \
         order by text_score(body, 'apple') desc limit 1 offset 1"
    );
    let offset_ids = query_ids_in_order(&ctx, &offset).await;
    assert_eq!(
        offset_ids,
        query_ids_in_order(&ctx, &offset_exact).await,
        "CDC pending-tail hybrid OFFSET must match the exact fallback window"
    );
    assert_eq!(offset_ids.len(), 1, "OFFSET window must contain one row");

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_stale_proof_with_pending_tail_falls_back_until_rebuild() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_stale_pending";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_two_ops_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_two_ops_batch(&[
            (1, "apple pie", "insert", "insert"),
            (2, "banana bread", "insert", "insert"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap()
            > 0
    );
    assert_eq!(split_count(table_name), 1);

    // Switch the CDC identity without rewriting data, then write a tail under
    // op2.  The only indexed prefix was built with op, so its proof is stale;
    // even though the tail is pending, the hybrid must not trust the prefix
    // and must fall back to exact visible rows until maintenance rebuilds.
    let mut properties: serde_json::Value =
        serde_json::from_str(&table_info.properties).unwrap();
    properties["lakesoul_cdc_change_column"] =
        serde_json::Value::String("op2".to_string());
    client
        .update_table_properties(&table_info.table_id, &properties.to_string())
        .await
        .unwrap();
    table
        .execute_upsert(cdc_two_ops_batch(&[
            (1, "apple pie", "insert", "delete"),
            (3, "apple crumble", "insert", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let exact_ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_ordered = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    for term in ["apple", "banana", "pie", "crumb", "bread"] {
        assert_eq!(
            query_ids(&ctx, &ordered(term)).await,
            query_ids(&ctx, &exact_ordered(term)).await,
            "stale CDC proof + pending tail must match exact current rows for '{term}'"
        );
    }
    assert_eq!(
        query_ids(&ctx, &ordered("apple")).await,
        vec![3],
        "the op2 delete of key 1 must hide the stale op-indexed apple pie row"
    );
    assert_eq!(
        query_id_bodies(&ctx, &wide_ordered("apple")).await,
        vec![(3, "apple crumble".to_string())]
    );
    assert!(query_ids(&ctx, &ordered("pie")).await.is_empty());

    // Rebuilding under op2 makes the prefix cover the active files with the
    // current identity; queries now serve the same current rows from the
    // rebuilt proof.
    let rebuilt = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(
        rebuilt > 0,
        "changing the CDC column plus pending tail must rebuild the stale proof"
    );
    // The rebuilt commit replaces the stale segment with one full split; old
    // split artifacts may stay on disk until GC, so assert on the resolved
    // commit view rather than the raw split-file count.
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("rebuilt CDC text commit");
    assert_eq!(view.segments.len(), 1);
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op2"));
    assert!(view.segments[0].covers_exactly_for(&files, Some("op2")));

    for term in ["apple", "banana", "pie", "crumb", "bread"] {
        assert_eq!(
            query_ids(&ctx, &ordered(term)).await,
            query_ids(&ctx, &exact_ordered(term)).await,
            "rebuilt CDC proof must match exact current rows for '{term}'"
        );
    }
    assert_eq!(
        query_ids(&ctx, &ordered("apple")).await,
        vec![3],
        "the rebuilt split must keep the op2 delete hidden and the tail insert visible"
    );
    assert!(query_ids(&ctx, &ordered("pie")).await.is_empty());

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_multi_round_tail_hybrid_tracks_tombstones_and_reinserts() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_multi_round_tail";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
            (3, "apple juice", "insert"),
            (4, "cherry tart", "insert"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap()
            > 0
    );
    assert_eq!(split_count(table_name), 1);

    // Two tail rounds without an intervening build: round 1 deletes key 1,
    // updates key 2 and inserts key 5; round 2 empties key 3, deletes key 2,
    // updates key 5 again, re-inserts key 1 and inserts key 6.  The raw tail
    // union {1,2,3,5,6} differs from the visible tail rows {1,3,5,6}; key 1
    // is both a tombstone in round 1 and a re-insert in round 2.
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "delete"),
            (2, "cherry crumble", "update"),
            (5, "apple scone", "insert"),
        ]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (3, "", "update"),
            (2, "cherry crumble", "delete"),
            (5, "banana muffin", "update"),
            (1, "apple reinsert", "insert"),
            (6, "date cake", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let exact_ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_ordered = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_exact = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    for term in [
        "apple", "cherry", "banana", "date", "pie", "scone", "muffin", "cake", "juice",
        "reinsert",
    ] {
        assert_eq!(
            query_ids(&ctx, &ordered(term)).await,
            query_ids(&ctx, &exact_ordered(term)).await,
            "multi-round CDC tail ordered hybrid must match exact current rows for '{term}'"
        );
        assert_eq!(
            query_id_bodies(&ctx, &wide_ordered(term)).await,
            query_id_bodies(&ctx, &wide_exact(term)).await,
            "multi-round CDC tail wide hybrid must match exact current bodies for '{term}'"
        );
    }
    assert_eq!(
        query_ids(&ctx, &ordered("apple")).await,
        vec![1],
        "re-inserted key 1 is the only current apple row; old key 1/key 3 are hidden"
    );
    assert_eq!(
        query_id_bodies(&ctx, &wide_ordered("apple")).await,
        vec![(1, "apple reinsert".to_string())],
        "re-insert must expose its new body, never the old tombstoned prefix body"
    );
    assert_eq!(
        query_ids(&ctx, &ordered("cherry")).await,
        vec![4],
        "key 2's cherry update was later deleted; only untouched key 4 remains"
    );
    assert_eq!(
        query_ids(&ctx, &ordered("banana")).await,
        vec![5],
        "key 5's second update must hide its earlier apple scone text"
    );
    assert!(query_ids(&ctx, &ordered("scone")).await.is_empty());
    assert_eq!(query_ids(&ctx, &ordered("date")).await, vec![6]);

    let filter = format!(
        "select id from {base} where text_match(body, 'apple') order by id limit 10"
    );
    assert_eq!(query_ids_in_order(&ctx, &filter).await, vec![1]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_int64_negative_primary_key_tail_hybrid_matches_exact() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_i64_negative_tail";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_int64_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_int64_batch(&[
            (-3, "apple pie", "insert"),
            (-2, "banana bread", "insert"),
            (-1, "apple juice", "insert"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap()
            > 0
    );
    assert_eq!(split_count(table_name), 1);

    // The CDC tail deletes negative key -3, updates negative key -2, empties
    // negative key -1, and inserts positive key 4.  The raw touched-set scan
    // must handle Int64 PKs including negatives and tombstones.
    table
        .execute_upsert(cdc_int64_batch(&[
            (-3, "apple pie", "delete"),
            (-2, "cherry tart", "update"),
            (-1, "", "update"),
            (4, "apple crumble", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let exact_ordered = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= -100 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_ordered = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_exact = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= -100 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    for term in ["apple", "cherry", "banana", "pie", "tart", "crumb", "juice"] {
        assert_eq!(
            query_ids_i64_in_order(&ctx, &ordered(term)).await,
            query_ids_i64_in_order(&ctx, &exact_ordered(term)).await,
            "negative-PK CDC tail ordered hybrid must match exact current rows for '{term}'"
        );
        assert_eq!(
            query_id_bodies_i64(&ctx, &wide_ordered(term)).await,
            query_id_bodies_i64(&ctx, &wide_exact(term)).await,
            "negative-PK CDC tail wide hybrid must match exact current bodies for '{term}'"
        );
    }
    assert_eq!(
        query_ids_i64_in_order(&ctx, &ordered("apple")).await,
        vec![4],
        "deleted -3 and emptied -1 must hide their prefix apple rows"
    );
    assert_eq!(
        query_id_bodies_i64(&ctx, &wide_ordered("cherry")).await,
        vec![(-2, "cherry tart".to_string())]
    );
    assert!(
        query_ids_i64_in_order(&ctx, &ordered("banana"))
            .await
            .is_empty()
    );
    assert!(
        query_ids_i64_in_order(&ctx, &ordered("juice"))
            .await
            .is_empty()
    );

    let filter = format!(
        "select id from {base} where text_match(body, 'apple') order by id limit 10"
    );
    assert_eq!(query_ids_i64_in_order(&ctx, &filter).await, vec![4]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_cdc_wide_projection_matches_exact_current_rows() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_wide_healthy";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
            (3, "apple juice", "insert"),
            (4, "cherry tart", "insert"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap()
            > 0
    );
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let wide_ordered = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_exact = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    for term in ["apple", "banana", "cherry"] {
        assert_eq!(
            query_id_bodies(&ctx, &wide_ordered(term)).await,
            query_id_bodies(&ctx, &wide_exact(term)).await,
            "healthy CDC wide projection must match exact current rows for '{term}'"
        );
    }
    assert_eq!(
        query_id_bodies(&ctx, &wide_ordered("apple")).await,
        vec![(1, "apple pie".to_string()), (3, "apple juice".to_string()),]
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_bucket_index_behind_tail_ranks_exact_visible_rows() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_readiness_multi";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[
            (1, "apple"),
            (2, "apple"),
            (3, "apple"),
            (4, "apple"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let filter_apple = format!(
        "select id from {base} where text_match(body, 'apple') order by id limit 10"
    );
    let ordered_apple = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    assert_eq!(query_ids(&ctx, &filter_apple).await, vec![1, 2, 3, 4]);
    assert_eq!(
        query_ids_in_order(&ctx, &ordered_apple).await,
        vec![1, 2, 3, 4]
    );

    let before_tail = split_count(table_name);
    table.execute_upsert(batch(&[(5, "apple")])).await.unwrap();
    assert_eq!(
        split_count(table_name),
        before_tail,
        "deferred tail append must not add an index split"
    );
    assert_eq!(
        query_ids(&ctx, &filter_apple).await,
        vec![1, 2, 3, 4, 5],
        "multi-bucket filter fallback must scan the lagging bucket too"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered_apple).await,
        vec![1, 2, 3, 4, 5],
        "multi-bucket score fallback must include tail rows in the exact global ranking"
    );

    let rebuilt =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert!(rebuilt > 0);
    assert_eq!(query_ids(&ctx, &filter_apple).await, vec![1, 2, 3, 4, 5]);
    assert_eq!(
        query_ids_in_order(&ctx, &ordered_apple).await,
        vec![1, 2, 3, 4, 5]
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_healthy_index_only_buckets_merge_with_pending_tail_exactly() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_hybrid_index_only";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, &str)> = (1u64..61)
        .map(|id| {
            let body = match id % 3 {
                0 => "apple banana apple",
                1 => "banana bread",
                _ => "apple apple",
            };
            (id, body)
        })
        .collect();
    table.execute_upsert(batch(&base_rows)).await.unwrap();

    let build_pending = |table_info: lakesoul_metadata_proto::entity::TableInfo,
                         partition_desc: String| {
        let client = Arc::clone(&client);
        async move {
            crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
                client,
                table_info,
                Default::default(),
                "body".to_string(),
                partition_desc,
            )
            .await
            .unwrap()
        }
    };
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(
        split_count(table_name),
        4,
        "base build covers all four buckets with one split each"
    );

    let active_buckets = |files: Vec<String>| {
        let mut counts = std::collections::BTreeMap::new();
        for file in files {
            let bucket = lakesoul_io::helpers::extract_hash_bucket_id(&file)
                .expect("hash bucket id");
            *counts.entry(bucket).or_insert(0usize) += 1;
        }
        counts
    };
    let base_files = active_buckets(
        client
            .get_data_files_by_table_name(table_name, "default")
            .await
            .unwrap(),
    );
    assert_eq!(
        base_files.values().copied().collect::<Vec<_>>(),
        vec![1, 1, 1, 1],
        "each bucket has one base data file"
    );

    // One bucket lags behind: its base is a single-split healthy index and a
    // tail row lands in it.  The other three buckets are healthy single-split
    // index-only participants.
    table
        .execute_upsert(batch(&[(500, "apple banana apple")]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        4,
        "deferred tail append must not build an index split"
    );
    let after_tail = active_buckets(
        client
            .get_data_files_by_table_name(table_name, "default")
            .await
            .unwrap(),
    );
    let mut per_bucket: Vec<usize> = after_tail.values().copied().collect();
    per_bucket.sort_unstable();
    assert_eq!(
        per_bucket,
        vec![1, 1, 1, 2],
        "exactly one bucket has a pending tail; three stay healthy"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let hybrid_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let hybrid_scored = |term: &str, k: usize| {
        format!(
            "select id, text_score(body, '{term}') as score from {base} \
             where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_scored = |term: &str, k: usize| {
        format!(
            "select id, text_score(body, '{term}') as score from {base} \
             where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    for (term, k) in [("apple banana", 4), ("apple", 3), ("banana", 4)] {
        let hybrid = query_ids_in_order(&ctx, &hybrid_ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            hybrid, exact,
            "index-only healthy participants must merge with pending rows in exact order for '{term}'"
        );

        let hybrid_scores = query_id_scores(&ctx, &hybrid_scored(term, k)).await;
        let exact_scores = query_id_scores(&ctx, &exact_scored(term, k)).await;
        assert_eq!(
            hybrid_scores.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            exact_scores.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            "score projection must keep the exact ranking for '{term}'"
        );
        for ((hybrid_id, hybrid_score), (exact_id, exact_score)) in
            hybrid_scores.iter().zip(&exact_scores)
        {
            assert_eq!(hybrid_id, exact_id);
            let tolerance = 1e-4 * exact_score.abs().max(1.0);
            assert!(
                (hybrid_score - exact_score).abs() <= tolerance,
                "hybrid score {hybrid_score} must match exact score {exact_score} for id {hybrid_id} and '{term}'"
            );
        }
        assert!(
            hybrid_scores.windows(2).all(|pair| pair[0].1 >= pair[1].1),
            "exposed scores must be non-increasing for '{term}'"
        );
    }
    assert!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'apple banana') order by id limit 200"
            )
        )
        .await
        .contains(&500),
        "the pending tail row must be returned by the index-only hybrid"
    );

    // An update overlapping healthy-bucket rows must be detected against all
    // prefix shards and fall back to exact visible rows.
    table
        .execute_upsert(batch(&[
            (1, "cherry"),
            (2, "cherry"),
            (3, "cherry"),
            (4, "cherry"),
            (5, "cherry"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 4);
    for (term, k) in [("apple banana", 4), ("apple", 3), ("banana", 4)] {
        let hybrid = query_ids_in_order(&ctx, &hybrid_ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            hybrid, exact,
            "a tail update overlapping healthy-bucket rows must fall back to exact rows for '{term}'"
        );
    }
    for term in ["apple", "banana"] {
        let ids = query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') order by id limit 200"
            ),
        )
        .await;
        assert!(
            (1..=5).all(|id| !ids.contains(&id)),
            "updated rows must be hidden under their new text"
        );
    }
    assert_eq!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'cherry') order by id limit 10"
            )
        )
        .await,
        vec![1, 2, 3, 4, 5]
    );

    // Catching up restores full coverage; the indexed match set must equal
    // the exact visible rows.
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc).await > 0);
    assert!(
        split_count(table_name) > 4,
        "catch-up builds delta prefix splits for the buckets with new rows"
    );
    for (term, k) in [("apple banana", 4), ("apple", 3), ("banana", 4)] {
        let indexed = query_ids_in_order(&ctx, &hybrid_ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            indexed, exact,
            "caught-up multi-split prefix must still match exact ranking for '{term}'"
        );
    }
    assert!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'apple banana') order by id limit 200"
            )
        )
        .await
        .contains(&500),
        "the caught-up tail row must remain visible"
    );

    // Append a new pending tail after the overlapping updates were caught up.
    // At least one updated bucket is now a non-clean multi-split healthy
    // bucket (its index still contains superseded rows), while the bucket
    // receiving key 501 is pending.  Non-clean healthy buckets must not enter
    // the r18/r19 index-only materialisation path; the mixed hybrid must still
    // return exact current rows with their current bodies.
    table
        .execute_upsert(batch(&[(501, "apple banana apple")]))
        .await
        .unwrap();
    assert!(
        split_count(table_name) >= 6,
        "overlapping update catch-up must leave multi-split healthy buckets plus a pending tail"
    );
    let wide_ordered = |term: &str, k: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let wide_exact = |term: &str, k: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    for (term, k) in [("apple", 10), ("banana", 8), ("cherry", 6)] {
        let hybrid = query_ids_in_order(&ctx, &hybrid_ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            hybrid, exact,
            "mixed non-clean healthy + pending tail must rank exact current rows for '{term}'"
        );
        assert_eq!(
            query_id_bodies(&ctx, &wide_ordered(term, k)).await,
            query_id_bodies(&ctx, &wide_exact(term, k)).await,
            "mixed non-clean healthy + pending tail wide projection must materialize current bodies for '{term}'"
        );
    }
    assert!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'apple banana') order by id limit 500"
            )
        )
        .await
        .contains(&501),
        "the new pending tail row must be visible with non-clean healthy buckets"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_index_only_with_multi_split_pending_tail_matches_exact() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_hybrid_mixed_multisplit";
    let probe_name = "text_search_tail_hybrid_mixed_multisplit_probe";
    let _ = client.drop_table(table_name, "default").await;
    let _ = client.drop_table(probe_name, "default").await;
    clean_table_dir(table_name);
    clean_table_dir(probe_name);

    // Map a handful of new keys to hash buckets in a disposable table so the
    // test can put a delta split and an unindexed tail in one bucket while
    // leaving the other buckets healthy single-split shards.  Base rows use
    // ids 1..=60, so the probed ids stay disjoint from the base coverage.
    let probe_builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index_mode(
        client.clone(),
        probe_name,
        probe_builder.build(),
        &[],
        None,
    )
    .await
    .unwrap();
    let probe_table = LakeSoulTable::for_name(probe_name).await.unwrap();
    let mut buckets: std::collections::HashMap<u32, Vec<u64>> =
        std::collections::HashMap::new();
    let mut seen_files: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    let mut target: Option<Vec<u64>> = None;
    for id in 1000u64..=1030 {
        probe_table
            .execute_upsert(batch(&[(id, "placeholder")]))
            .await
            .unwrap();
        let files = client
            .get_data_files_by_table_name(probe_name, "default")
            .await
            .unwrap();
        let new_file = files
            .iter()
            .find(|path| !seen_files.contains(*path))
            .expect("each single-row upsert writes a new data file")
            .clone();
        seen_files.extend(files.iter().cloned());
        let bucket = lakesoul_io::helpers::extract_hash_bucket_id(&new_file)
            .expect("bucket id in data file name");
        let ids = buckets.entry(bucket).or_default();
        ids.push(id);
        if ids.len() >= 3 {
            target = Some(ids.clone());
            break;
        }
    }
    let target = target.expect("probe must find three keys in one bucket");
    let delta_ids = [target[0], target[1]];
    let tail_id = target[2];
    let _ = client.drop_table(probe_name, "default").await;
    clean_table_dir(probe_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, &str)> = (1u64..=60)
        .map(|id| {
            let body = match id % 3 {
                0 => "apple banana apple",
                1 => "banana bread",
                _ => "apple apple",
            };
            (id, body)
        })
        .collect();
    table.execute_upsert(batch(&base_rows)).await.unwrap();

    let build_pending = |table_info: lakesoul_metadata_proto::entity::TableInfo,
                         partition_desc: String| {
        let client = Arc::clone(&client);
        async move {
            crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
                client,
                table_info,
                Default::default(),
                "body".to_string(),
                partition_desc,
            )
            .await
            .unwrap()
        }
    };
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(
        split_count(table_name),
        4,
        "base build covers all four buckets with one split each"
    );

    // One bucket catches up once: only that bucket receives a delta prefix
    // split, so the other three remain single-split healthy index-only
    // shards and the target bucket's pending prefix is a two-split shard.
    table
        .execute_upsert(batch(&[
            (delta_ids[0], "banana apple apple"),
            (delta_ids[1], "apple banana"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(
        split_count(table_name),
        5,
        "only the target bucket gains a delta split"
    );

    // A third key in the same target bucket is the unindexed tail; no other
    // bucket receives a tail row.
    table
        .execute_upsert(batch(&[(tail_id, "apple banana apple")]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        5,
        "deferred tail append must not build an index split"
    );
    let mut per_bucket: Vec<usize> = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap()
        .into_iter()
        .fold(std::collections::BTreeMap::new(), |mut counts, file| {
            let bucket = lakesoul_io::helpers::extract_hash_bucket_id(&file)
                .expect("hash bucket id");
            *counts.entry(bucket).or_insert(0usize) += 1;
            counts
        })
        .values()
        .copied()
        .collect();
    per_bucket.sort_unstable();
    assert_eq!(
        per_bucket,
        vec![1, 1, 1, 3],
        "three healthy single-split buckets and one two-split-prefix pending bucket"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let hybrid_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    // `id >= 1` is always true and acts as a residual predicate: it forces the
    // exact whole-query BM25 fallback over the same visible rows, providing
    // the reference ranking for the hybrid path.
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    for (term, k) in [("apple banana", 4), ("apple", 3), ("banana", 4)] {
        let hybrid = query_ids_in_order(&ctx, &hybrid_ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            hybrid, exact,
            "healthy index-only buckets must merge with a multi-split pending prefix and tail in exact order for '{term}'"
        );
    }
    let ids = query_ids(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'apple banana') order by id limit 200"
        ),
    )
    .await;
    assert!(
        ids.contains(&tail_id) && delta_ids.iter().all(|id| ids.contains(id)),
        "the multi-split pending prefix rows and tail row must all be returned"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_only_tail_hybrid_matches_exact_ranking_and_tail_updates_use_touched_set()
{
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_hybrid";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[
            (1, "apple banana apple"),
            (2, "apple apple"),
            (3, "banana banana banana"),
            (4, "apple"),
            (5, "banana"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0);
    assert_eq!(split_count(table_name), 1);

    // Append-only tail: new keys only, so the covered index remains current
    // for every prefix row.  The hybrid reads prefix candidates plus the exact
    // tail and rescores both under inclusive global BM25 statistics.
    table
        .execute_upsert(batch(&[
            (6, "apple banana"),
            (7, "banana apple apple apple"),
            (8, "apple apple apple apple"),
            (9, "cherry"),
        ]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        1,
        "deferred append must not build a delta index"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let hybrid_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    // `id >= 1` is always true and acts as a residual predicate: it forces the
    // exact whole-query BM25 fallback over the same visible rows, providing
    // the reference ranking for the hybrid path.
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    // The single-split base prefix is exact-cover and mutation-free, so the
    // ID-only ordered queries below keep that prefix on the PK/score
    // index-only path and read only the unindexed tail as full rows; the
    // score/body projections further down still use the full-row merge path.
    for (term, k) in [
        ("apple banana", 2),
        ("apple banana", 3),
        ("apple", 2),
        ("banana", 2),
        ("apple banana apple", 4),
    ] {
        let hybrid = query_ids_in_order(&ctx, &hybrid_ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            hybrid, exact,
            "append-only tail hybrid ranking must match exact visible-row ranking for '{term}' limit {k}"
        );
    }
    let hybrid_scores = query_id_scores(
        &ctx,
        &format!(
            "select id, text_score(body, 'apple banana') as score from {base} \
             where text_match(body, 'apple banana') \
             order by score desc limit 3"
        ),
    )
    .await;
    let exact_scores = query_id_scores(
        &ctx,
        &format!(
            "select id, text_score(body, 'apple banana') as score from {base} \
             where text_match(body, 'apple banana') and id >= 1 \
             order by score desc limit 3"
        ),
    )
    .await;
    assert_eq!(
        hybrid_scores.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        exact_scores.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        "hybrid score projection must match exact ordering"
    );
    for ((_, hybrid_score), (_, exact_score)) in hybrid_scores.iter().zip(&exact_scores) {
        assert!(
            (*hybrid_score - *exact_score).abs() < 1e-6,
            "hybrid BM25 score {hybrid_score} must match exact score {exact_score}"
        );
    }
    let projected = ctx
        .sql(&format!(
            "select id, body from {base} where text_match(body, 'apple banana') \
             order by text_score(body, 'apple banana') desc limit 2"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let projected_rows: usize = projected.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(projected_rows, 2, "non-PK projection must keep full rows");

    // Tail touched-set: updating indexed keys in the tail no longer rejects
    // the hybrid.  The prefix collector excludes every tail-touched PK before
    // top-k truncation, the exact tail supplies the current versions, and the
    // global statistics exclude those superseded prefix documents as well, so
    // both order and scores must match the exact MOR scan.
    table
        .execute_upsert(batch(&[(1, "cherry"), (2, "apple banana apple apple")]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);
    let full_set = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') order by id limit 20"
        )
    };
    let exact_set = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 20"
        )
    };
    for (term, expected) in [
        ("apple banana", vec![2, 3, 4, 5, 6, 7, 8]),
        ("apple", vec![2, 4, 6, 7, 8]),
        ("banana", vec![2, 3, 5, 6, 7]),
        ("cherry", vec![1, 9]),
    ] {
        let hybrid = query_ids(&ctx, &full_set(term)).await;
        let exact = query_ids(&ctx, &exact_set(term)).await;
        assert_eq!(
            hybrid, expected,
            "touched-set hybrid must return the current visible match set for '{term}'"
        );
        assert_eq!(
            hybrid, exact,
            "touched-set hybrid match set must equal the exact visible rows for '{term}'"
        );
    }
    // The prefix must drop tail-touched keys from its live statistics, since
    // the exact tail supplies them; otherwise the updated row's stale prefix
    // document would be counted twice and id6 would rank too high.  With
    // exclusion-aware statistics the hybrid and live exact fallback must agree.
    let hybrid_apple_banana =
        query_ids_in_order(&ctx, &hybrid_ordered("apple banana", 3)).await;
    let exact_apple_banana =
        query_ids_in_order(&ctx, &exact_ordered("apple banana", 3)).await;
    assert_eq!(
        hybrid_apple_banana,
        vec![2, 7, 6],
        "prefix+tail statistics count every live tail row exactly once"
    );
    assert_eq!(
        exact_apple_banana,
        vec![2, 7, 6],
        "live exact fallback ranks on the current visible rows only"
    );
    assert!(
        !query_ids(&ctx, &full_set("apple")).await.contains(&1)
            && !query_ids(&ctx, &full_set("banana")).await.contains(&1),
        "the updated indexed row must be hidden under its new text"
    );

    // Full-row (wide) projections use the same collector-level touched-set
    // exclusions: the clean prefix reader is narrowed to covered files, the
    // stale tail-touched rows are excluded before candidates are read, and
    // the exact tail supplies the current bodies.  Inclusive statistics may
    // reorder scores, so compare the current row set/bodies with the exact
    // fallback rather than locking an order.
    let projected_rows = ctx
        .sql(&format!(
            "select id, body from {base} where text_match(body, 'apple') \
             order by text_score(body, 'apple') desc limit 20"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut projected_bodies: Vec<(u64, String)> = Vec::new();
    for batch in &projected_rows {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let bodies = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            projected_bodies.push((ids.value(row), bodies.value(row).to_string()));
        }
    }
    assert!(
        projected_bodies
            .iter()
            .any(|(id, body)| *id == 2 && body == "apple banana apple apple"),
        "full-row fallback must expose the updated body: {projected_bodies:?}"
    );
    assert!(
        !projected_bodies.iter().any(|(id, _)| *id == 1),
        "wide touched-set hybrid must not expose the stale prefix body: {projected_bodies:?}"
    );
    let wide_sql = |term: &str, limit: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {limit}"
        )
    };
    let wide_exact_sql = |term: &str, limit: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {limit}"
        )
    };
    assert_eq!(
        query_id_bodies(&ctx, &wide_sql("apple", 20)).await,
        query_id_bodies(&ctx, &wide_exact_sql("apple", 20)).await,
        "wide touched-set hybrid must expose the current rows/bodies for apple"
    );

    // An update to empty text produces no matching tail document, but its raw
    // PK is still tail-touched: the old prefix document must be excluded from
    // apple/banana matches while the newly appended key remains searchable.
    table
        .execute_upsert(batch(&[(2, ""), (10, "apple banana")]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);
    for (term, expected) in [
        ("apple banana", vec![3, 4, 5, 6, 7, 8, 10]),
        ("apple", vec![4, 6, 7, 8, 10]),
        ("banana", vec![3, 5, 6, 7, 10]),
    ] {
        let hybrid = query_ids(&ctx, &full_set(term)).await;
        let exact = query_ids(&ctx, &exact_set(term)).await;
        assert_eq!(
            hybrid, expected,
            "empty-text touched-set hybrid must return the current match set for '{term}'"
        );
        assert_eq!(
            hybrid, exact,
            "empty-text touched-set hybrid match set must equal exact rows for '{term}'"
        );
    }
    assert!(
        !query_ids(&ctx, &full_set("apple")).await.contains(&2)
            && !query_ids(&ctx, &full_set("banana")).await.contains(&2),
        "an update to empty text must hide the old prefix document"
    );
    let wide_rows = query_id_bodies(&ctx, &wide_sql("apple", 20)).await;
    assert!(
        wide_rows
            .iter()
            .any(|(id, body)| *id == 10 && body == "apple banana"),
        "wide touched-set hybrid must expose the newly appended body: {wide_rows:?}"
    );
    assert!(
        !wide_rows.iter().any(|(id, _)| *id == 2),
        "an empty-text tail update must hide the old prefix body from wide queries: {wide_rows:?}"
    );
    assert_eq!(
        wide_rows,
        query_id_bodies(&ctx, &wide_exact_sql("apple", 20)).await,
        "wide touched-set hybrid must match the exact current rows after an empty-text update"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &hybrid_ordered("cherry", 10)).await,
        vec![1, 9],
        "touched cherry rows keep their PK order under live statistics"
    );

    // Wide projection with the score exposed still ranks through the narrow
    // index-only candidate path and materialises only the kept rows; the
    // score column and current bodies must both survive that projection.
    let wide_scored = query_id_body_scores(
        &ctx,
        &format!(
            "select id, body, text_score(body, 'cherry') as score from {base} \
             where text_match(body, 'cherry') \
             order by text_score(body, 'cherry') desc limit 10"
        ),
    )
    .await;
    assert_eq!(
        wide_scored.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
        vec![1, 9],
        "wide score projection must keep the ranked row order"
    );
    assert!(
        wide_scored.iter().all(|(_, body, score)| body == "cherry"
            && score.is_finite()
            && *score > 0.0),
        "wide score projection must expose current bodies and finite scores: {wide_scored:?}"
    );

    // A projection without the primary key at all cannot use the PK/score
    // output directly, but the narrow ranking plus top-k materialisation must
    // still produce the same current body set as the exact fallback.
    let body_only_sql = |base: &str, residual: bool| {
        let residual = if residual { " and id >= 1" } else { "" };
        format!(
            "select body from {base} where text_match(body, 'apple'){residual} \
             order by text_score(body, 'apple') desc limit 20"
        )
    };
    assert_eq!(
        query_bodies(&ctx, &body_only_sql(&base, false)).await,
        query_bodies(&ctx, &body_only_sql(&base, true)).await,
        "body-only wide projection must materialise the current rows matching exact"
    );

    // Maintenance rebuilds the shard over all active files.  The physical
    // index may still contain dead documents from the tail updates (inclusive
    // statistics, §5.3), so scores may differ from the live exact reference;
    // the returned visible row set must match and stale versions stay hidden.
    let rebuilt =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert!(rebuilt > 0);
    for term in ["apple banana", "apple", "banana", "cherry"] {
        let indexed = query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') \
                 order by id limit 20"
            ),
        )
        .await;
        let exact = query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') and id >= 1 \
                 order by id limit 20"
            ),
        )
        .await;
        assert_eq!(
            indexed, exact,
            "rebuilt index match set must equal exact visible rows for '{term}'"
        );
    }
    assert_eq!(
        query_ids(
            &ctx,
            &format!("select id from {base} where text_match(body, 'cherry') order by id limit 20")
        )
        .await,
        vec![1, 9],
        "updated and newly appended non-matching rows remain visible under their new text"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clean_multi_split_append_only_is_index_only_and_overlap_invalidates_chain() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_clean_multisplit_chain";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    // Deferred writes make each catch-up shape deterministic: a base rebuild,
    // append-only deltas, an overlapping delta, an empty-text overlap and then
    // an analyzer-change full rebuild.
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let body_for = |id: u64| match id % 3 {
        0 => "apple banana apple",
        1 => "banana bread",
        _ => "apple apple",
    };
    let base_rows: Vec<(u64, &str)> = (1u64..=100).map(|id| (id, body_for(id))).collect();
    table.execute_upsert(batch(&base_rows)).await.unwrap();

    let build_pending = |table_info: lakesoul_metadata_proto::entity::TableInfo,
                         partition_desc: String| {
        let client = Arc::clone(&client);
        async move {
            crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
                client,
                table_info,
                Default::default(),
                "body".to_string(),
                partition_desc,
            )
            .await
            .unwrap()
        }
    };
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(split_count(table_name), 1);
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 1);
    assert!(view.segments[0].clean_chain, "clean base build");

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    // A residual PK predicate forces the exact whole-query fallback over the
    // same visible rows, giving the reference ranking for the fast path.
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };

    // Two append-only rounds extend the clean chain to three splits.
    for round in 0..2u64 {
        let start = 200 + round * 100;
        let rows: Vec<(u64, &str)> =
            (start..start + 20).map(|id| (id, body_for(id))).collect();
        table.execute_upsert(batch(&rows)).await.unwrap();
        let table_info = client
            .get_table_info_by_table_name(table_name, "default")
            .await
            .unwrap()
            .expect("table info");
        assert!(build_pending(table_info, partition_desc.clone()).await > 0);
        assert_eq!(split_count(table_name), 2 + round as usize);
        let view = latest_text_commit(&client, table_name).await;
        assert_eq!(view.segments.len(), 2 + round as usize);
        assert!(
            view.segments.iter().all(|segment| segment.clean_chain),
            "append-only round {round} must extend the clean chain"
        );
        let active = client
            .get_data_files_by_table_name(table_name, "default")
            .await
            .unwrap();
        assert!(
            lakesoul_text::text_index_only_cover(&view.segments, &active, None),
            "clean append-only multi-split commit must qualify for index-only"
        );
        for (term, k) in [("apple banana", 5), ("banana", 6), ("apple", 6)] {
            let fast = query_ids_in_order(&ctx, &ordered(term, k)).await;
            let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
            assert_eq!(
                fast, exact,
                "clean multi-split index-only must match exact ranking for '{term}' at round {round}"
            );
        }
    }

    // Updating keys that live in the base and first delta invalidates the
    // chain; the new key still appears, and stale versions must be hidden.
    table
        .execute_upsert(batch(&[
            (1, "cherry"),
            (202, "date"),
            (500, "apple banana"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(split_count(table_name), 4);
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 4);
    assert!(
        view.segments[..3].iter().all(|segment| segment.clean_chain),
        "earlier append-only splits stay clean"
    );
    assert!(
        !view.segments[3].clean_chain,
        "a delta touching base/delta keys must invalidate the clean chain"
    );
    let active = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(!lakesoul_text::text_index_only_cover(
        &view.segments,
        &active,
        None
    ));
    assert!(
        view.mutation_head.is_some() && view.mutation_records > 0,
        "an overlapping non-CDC delta must publish a mutation chain"
    );
    assert!(
        lakesoul_text::text_mutation_incremental_ready(
            &view.segments,
            &active,
            None,
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "clean prefix plus mutation-backed delta must cover every active file"
    );
    for term in ["apple banana", "banana", "cherry", "date"] {
        let fast = query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') order by id limit 100"
            ),
        )
        .await;
        let exact = query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') and id >= 1 \
                 order by id limit 100"
            ),
        )
        .await;
        assert_eq!(
            fast, exact,
            "overlapping multi-split commit must keep exact visible rows for '{term}'"
        );
    }
    assert_eq!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'cherry') order by id limit 10"
            ),
        )
        .await,
        vec![1]
    );
    assert_eq!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'date') order by id limit 10"
            ),
        )
        .await,
        vec![202]
    );
    for (term, k) in [("apple banana", 5), ("banana", 6), ("cherry", 4)] {
        let fast = query_ids_in_order(&ctx, &ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            fast, exact,
            "mutation-backed non-CDC index-only must match exact ranking for '{term}'"
        );
    }

    // An update to empty text produces no new document for that key, but it
    // still makes the base split's document stale.  The raw-PK check must
    // invalidate the clean chain even though only the new key is indexed.
    table
        .execute_upsert(batch(&[(2, ""), (501, "apple banana")]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(split_count(table_name), 5);
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 5);
    assert!(
        !view.segments[4].clean_chain,
        "an update to empty text must invalidate the clean chain via its raw PK"
    );
    let active = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(
        view.mutation_head.is_some() && view.mutation_records > 0,
        "empty-text overlap must extend the mutation chain"
    );
    assert!(
        lakesoul_text::text_mutation_incremental_ready(
            &view.segments,
            &active,
            None,
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "mutation chain must cover the empty-text update's data file"
    );
    let apple_ids = query_ids(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'apple') order by id limit 100"
        ),
    )
    .await;
    let exact_apple = query_ids(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'apple') and id >= 1 \
             order by id limit 100"
        ),
    )
    .await;
    assert_eq!(
        apple_ids, exact_apple,
        "empty-text update must hide the old apple document"
    );
    assert!(
        !apple_ids.contains(&2),
        "the row whose text became empty must not match its old text"
    );
    assert!(
        apple_ids.contains(&501),
        "the new non-empty key in the same delta must remain searchable"
    );

    // An analyzer change forces a full rebuild from the current visible rows:
    // old versions and empty-text rows are dropped, the chain becomes clean
    // again and the index-only path must still match exact ranking.
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let mut new_configs = text_configs();
    new_configs[0].params.tokenizer = "default".to_string();
    let mut properties: serde_json::Value =
        serde_json::from_str(&table_info.properties).unwrap();
    properties["text_index_columns"] = serde_json::Value::String(
        crate::text_index::text_index_columns_to_json(&new_configs),
    );
    client
        .update_table_properties(&table_info.table_id, &properties.to_string())
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc).await > 0);
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(
        view.segments.len(),
        1,
        "analyzer mismatch must rebuild the whole shard into one split"
    );
    assert!(
        view.segments[0].clean_chain,
        "full rebuild from merged visible rows must be clean"
    );
    assert!(
        view.mutation_head.is_none() && view.mutation_records == 0,
        "a full rebuild must clear the non-CDC mutation chain"
    );
    assert_eq!(
        view.segments[0].num_docs, 141,
        "142 unique keys minus the one empty-text row must survive the rebuild"
    );
    let active = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(lakesoul_text::text_index_only_cover(
        &view.segments,
        &active,
        None
    ));
    for (term, k) in [("apple banana", 5), ("banana", 6), ("apple", 6)] {
        let fast = query_ids_in_order(&ctx, &ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            fast, exact,
            "rebuilt clean split must match exact ranking for '{term}'"
        );
    }
    let cherry_ids = query_ids(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'cherry') order by id limit 10"
        ),
    )
    .await;
    assert_eq!(cherry_ids, vec![1]);
    let date_ids = query_ids(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'date') order by id limit 10"
        ),
    )
    .await;
    assert_eq!(date_ids, vec![202]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_split_prefix_append_only_tail_hybrid_matches_exact_ranking() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_hybrid_multisplit";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, &str)> = (1u64..41)
        .map(|id| {
            let body = match id % 3 {
                0 => "apple banana apple",
                1 => "banana bread",
                _ => "apple apple",
            };
            (id, body)
        })
        .collect();
    table.execute_upsert(batch(&base_rows)).await.unwrap();

    let build_pending = |table_info: lakesoul_metadata_proto::entity::TableInfo,
                         partition_desc: String| {
        let client = Arc::clone(&client);
        async move {
            crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
                client,
                table_info,
                Default::default(),
                "body".to_string(),
                partition_desc,
            )
            .await
            .unwrap()
        }
    };
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(split_count(table_name), 1, "base build has one split");
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 1);
    assert!(view.segments[0].clean_chain, "clean base build");

    // First deferred round is caught up as a delta split: the prefix now
    // consists of two splits that together cover only the base + round-one
    // files, which is the normal incremental-catch-up shape.
    let round_one: Vec<(u64, &str)> = (100u64..120)
        .map(|id| {
            let body = if id % 2 == 0 {
                "banana apple apple"
            } else {
                "apple banana"
            };
            (id, body)
        })
        .collect();
    table.execute_upsert(batch(&round_one)).await.unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(
        split_count(table_name),
        2,
        "catching up the first round must append one delta split"
    );
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 2);
    assert!(
        view.segments.iter().all(|segment| segment.clean_chain),
        "append-only delta must extend the clean chain"
    );
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(
        lakesoul_text::text_index_only_cover(&view.segments, &files, None),
        "two clean append-only splits must qualify for the multi-split index-only path"
    );

    // Second round stays deferred: it is the unindexed tail after the two-split
    // prefix, so the hybrid must read candidates from both prefix splits and
    // scan only the tail exactly.
    let tail_rows: Vec<(u64, &str)> = (200u64..220)
        .map(|id| {
            let body = match id % 3 {
                0 => "apple banana",
                1 => "banana banana",
                _ => "apple apple apple",
            };
            (id, body)
        })
        .collect();
    table.execute_upsert(batch(&tail_rows)).await.unwrap();
    assert_eq!(
        split_count(table_name),
        2,
        "deferred tail append must not add a split"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let hybrid_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    for (term, k) in [("apple banana", 3), ("apple", 2), ("banana", 4)] {
        let hybrid = query_ids_in_order(&ctx, &hybrid_ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            hybrid, exact,
            "multi-split prefix hybrid must match exact global ranking for '{term}' limit {k}"
        );
    }

    // Update one key indexed in each prefix split.  Both prefix splits must be
    // filtered in the collector: the touched-set exclusion is applied per
    // split before each split truncates its top-k, so neither the base nor the
    // delta stale version can occupy a slot or outrank the tail version.
    table
        .execute_upsert(batch(&[(1, "cherry"), (101, "cherry")]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 2);
    let full_set = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') order by id limit 30"
        )
    };
    let exact_set = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 30"
        )
    };
    // The visible match sets cover every matching row and the live statistics
    // exclude tail-touched prefix copies, so they must equal the exact scan.
    for term in ["apple banana", "apple", "banana", "cherry"] {
        let hybrid = query_ids(&ctx, &full_set(term)).await;
        let exact = query_ids(&ctx, &exact_set(term)).await;
        assert_eq!(
            hybrid, exact,
            "touched-set hybrid match set must equal exact visible rows for '{term}'"
        );
    }
    for term in ["apple", "banana"] {
        let ids = query_ids(&ctx, &full_set(term)).await;
        assert!(
            !ids.contains(&1) && !ids.contains(&101),
            "updated rows from both prefix splits must be hidden under their new text"
        );
    }
    assert_eq!(
        query_ids_in_order(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'cherry') \
                 order by text_score(body, 'cherry') desc limit 10"
            )
        )
        .await,
        vec![1, 101],
        "both tail-updated rows must be returned once, ordered by PK on a tie"
    );

    // Wide projection over the clean two-split prefix uses the full-row
    // touched-set path: both prefix splits are narrowed to the covered files
    // and exclusions hide the updated base/delta rows before candidates are
    // read, while the exact tail supplies the current bodies.
    let wide_sql = |term: &str, limit: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {limit}"
        )
    };
    let wide_exact_sql = |term: &str, limit: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {limit}"
        )
    };
    for term in ["apple", "banana", "cherry"] {
        let wide = query_id_bodies(&ctx, &wide_sql(term, 200)).await;
        let exact = query_id_bodies(&ctx, &wide_exact_sql(term, 200)).await;
        assert_eq!(
            wide, exact,
            "wide multi-split touched-set hybrid must match current rows/bodies for '{term}'"
        );
    }
    let wide_cherry = query_id_bodies(&ctx, &wide_sql("cherry", 10)).await;
    assert_eq!(
        wide_cherry,
        vec![(1, "cherry".to_string()), (101, "cherry".to_string())],
        "wide query must expose both current bodies and hide the stale base/delta versions"
    );

    // Catching up the tail appends a third split; the indexed match set must
    // equal the exact visible rows.  The new rows update keys already present
    // in both earlier splits, so the proof must reject this chain.
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc).await > 0);
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 3);
    assert!(
        view.segments[..2].iter().all(|segment| segment.clean_chain),
        "earlier append-only splits stay clean"
    );
    assert!(
        !view.segments[2].clean_chain,
        "an overlapping delta must invalidate the clean chain"
    );
    let active_files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(
        !lakesoul_text::text_index_only_cover(&view.segments, &active_files, None),
        "an overlapping multi-split commit must keep the full-row path"
    );
    for term in ["apple banana", "apple", "banana"] {
        let indexed = query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') order by id limit 30"
            ),
        )
        .await;
        let exact = query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') and id >= 1 \
                 order by id limit 30"
            ),
        )
        .await;
        assert_eq!(
            indexed, exact,
            "caught-up multi-split index match set must equal exact rows for '{term}'"
        );
    }
    assert_eq!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'cherry') order by id limit 30"
            )
        )
        .await,
        vec![1, 101],
        "updated prefix rows remain visible under their new text"
    );

    // The third delta overlaps both earlier splits, so the prefix no longer
    // has the clean proof.  Wide projection must keep the previous fallback
    // (no clean-prefix narrowing and no touched-set shortcut) and still expose
    // the same current rows/bodies as the exact scan.
    for term in ["apple", "banana", "cherry"] {
        let wide = query_id_bodies(&ctx, &wide_sql(term, 30)).await;
        let exact = query_id_bodies(&ctx, &wide_exact_sql(term, 30)).await;
        assert_eq!(
            wide, exact,
            "non-clean multi-split wide query must fall back to exact current rows for '{term}'"
        );
    }

    // A further deferred update leaves the non-clean three-split prefix with a
    // pending overlapping tail.  r22 extends the touched-set exclusions to
    // non-clean full-row prefixes as well: the prefix reader reads the active
    // files with the tail-touched PK excluded, and the exact tail scan supplies
    // the current version.  Match sets (all matches, order by id), current
    // bodies, and live-statistics ranking must still equal the exact visible
    // rows.
    table.execute_upsert(batch(&[(1, "date")])).await.unwrap();
    assert_eq!(split_count(table_name), 3);
    let mut wide_apple = query_id_bodies(&ctx, &wide_sql("apple", 200)).await;
    let mut exact_apple = query_id_bodies(&ctx, &wide_exact_sql("apple", 200)).await;
    assert!(
        wide_apple.iter().all(|(id, _)| *id != 1),
        "non-clean prefix touched-set must hide the old apple body: {wide_apple:?}"
    );
    wide_apple.sort_by_key(|(id, _)| *id);
    exact_apple.sort_by_key(|(id, _)| *id);
    assert_eq!(
        wide_apple, exact_apple,
        "non-clean prefix touched-set wide apples must equal exact current rows"
    );
    let apple_set = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') order by id limit 300"
        )
    };
    let exact_set = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 300"
        )
    };
    for term in ["apple", "banana"] {
        assert_eq!(
            query_ids(&ctx, &apple_set(term)).await,
            query_ids(&ctx, &exact_set(term)).await,
            "non-clean prefix touched-set match set must equal exact rows for '{term}'"
        );
    }
    assert_eq!(
        query_id_bodies(&ctx, &wide_sql("date", 10)).await,
        vec![(1, "date".to_string())],
        "non-clean prefix touched-set must expose the updated tail body"
    );
    for term in ["date", "cherry"] {
        let ordered = format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        );
        let exact_ordered = format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        );
        assert_eq!(
            query_ids_in_order(&ctx, &ordered).await,
            query_ids_in_order(&ctx, &exact_ordered).await,
            "non-clean prefix touched-set ordering must match exact for '{term}'"
        );
    }

    // An empty-text update on the same non-clean prefix must still hide the
    // superseded prefix rows from both wide and narrow results.
    table.execute_upsert(batch(&[(2, "")])).await.unwrap();
    assert_eq!(split_count(table_name), 3);
    let wide_apple = query_id_bodies(&ctx, &wide_sql("apple", 200)).await;
    assert!(
        wide_apple.iter().all(|(id, _)| *id != 1 && *id != 2),
        "empty-text update must hide stale non-clean prefix bodies: {wide_apple:?}"
    );
    let mut wide_banana = query_id_bodies(&ctx, &wide_sql("banana", 200)).await;
    let mut exact_banana = query_id_bodies(&ctx, &wide_exact_sql("banana", 200)).await;
    assert!(
        wide_banana.iter().all(|(id, _)| *id != 1 && *id != 2),
        "empty-text update must hide stale banana bodies: {wide_banana:?}"
    );
    wide_banana.sort_by_key(|(id, _)| *id);
    exact_banana.sort_by_key(|(id, _)| *id);
    assert_eq!(
        wide_banana, exact_banana,
        "empty-text touched-set wide rows must equal exact current rows"
    );
    for term in ["apple", "banana"] {
        assert_eq!(
            query_ids(&ctx, &apple_set(term)).await,
            query_ids(&ctx, &exact_set(term)).await,
            "empty-text touched-set match set must equal exact rows for '{term}'"
        );
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tail_touched_set_budget_allows_10000_keys_and_falls_back_above() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_touched_budget";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    // 10,001 base rows.  A single tail round updating exactly 10,000 keys is
    // the internal touched-set budget; updating the last key crosses it and
    // must fall back to exact visible rows.
    let base_rows: Vec<(u64, &str)> = (1u64..=10001).map(|id| (id, "apple")).collect();
    table.execute_upsert(batch(&base_rows)).await.unwrap();

    let build_pending = |table_info: lakesoul_metadata_proto::entity::TableInfo,
                         partition_desc: String| {
        let client = Arc::clone(&client);
        async move {
            crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
                client,
                table_info,
                Default::default(),
                "body".to_string(),
                partition_desc,
            )
            .await
            .unwrap()
        }
    };
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(build_pending(table_info, partition_desc).await > 0);
    let base_splits = split_count(table_name);
    assert!(
        base_splits >= 1,
        "base build must publish at least one split"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };

    // Exactly 10,000 touched keys: the touched-set hybrid is still allowed.
    let tail_rows: Vec<(u64, &str)> = (1u64..=10000).map(|id| (id, "banana")).collect();
    table.execute_upsert(batch(&tail_rows)).await.unwrap();
    assert_eq!(
        split_count(table_name),
        base_splits,
        "pending tail updates must not build a split"
    );
    let all_updated: Vec<u64> = (1u64..=10000).collect();
    assert_eq!(
        query_ids(&ctx, &ordered("banana", 10000)).await,
        all_updated,
        "10,000 touched keys must return every current banana row"
    );
    assert_eq!(
        query_ids(&ctx, &exact_ordered("banana", 10000)).await,
        all_updated,
        "exact visible banana rows must match the touched-set result at the budget boundary"
    );
    assert_eq!(
        query_ids(&ctx, &ordered("apple", 10)).await,
        vec![10001],
        "the untouched prefix row must remain visible at the touched-set budget"
    );

    // One more touched key exceeds MAX_TOUCHED_KEYS: exact fallback must hide
    // every superseded prefix row and return all 10,001 current rows.
    table
        .execute_upsert(batch(&[(10001, "banana")]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), base_splits);
    let all_current: Vec<u64> = (1u64..=10001).collect();
    assert_eq!(
        query_ids(&ctx, &ordered("banana", 10001)).await,
        all_current,
        "10,001 touched keys must fall back to every current banana row"
    );
    assert_eq!(
        query_ids(&ctx, &exact_ordered("banana", 10001)).await,
        all_current,
        "exact visible banana rows must match the over-budget fallback"
    );
    assert!(
        query_ids(&ctx, &ordered("apple", 10)).await.is_empty(),
        "over-budget fallback must hide the superseded apple prefix rows"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_tail_raw_touched_budget_counts_tombstones() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_tail_budget";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, &str, &str)> =
        (1u64..=10001).map(|id| (id, "apple", "insert")).collect();
    table.execute_upsert(cdc_batch(&base_rows)).await.unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap()
            > 0
    );
    assert_eq!(split_count(table_name), 1);

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };

    // 9,000 updates + 1,000 delete tombstones: raw touched keys are exactly
    // 10,000 (the internal budget), even though only 9,000 tail rows are
    // visible.  Tombstones must count toward the touched-set budget.
    let mut tail_rows: Vec<(u64, &str, &str)> = Vec::with_capacity(10_000);
    tail_rows.extend((1u64..=9000).map(|id| (id, "banana", "insert")));
    tail_rows.extend((9001u64..=10000).map(|id| (id, "apple", "delete")));
    table.execute_upsert(cdc_batch(&tail_rows)).await.unwrap();
    assert_eq!(split_count(table_name), 1);
    let bananas: Vec<u64> = (1u64..=9000).collect();
    assert_eq!(
        query_ids(&ctx, &ordered("banana", 10_000)).await,
        bananas,
        "10,000 raw touched keys (9,000 updates + 1,000 tombstones) must stay on the hybrid path"
    );
    assert_eq!(
        query_ids(&ctx, &exact_ordered("banana", 10_000)).await,
        bananas
    );
    assert_eq!(
        query_ids(&ctx, &ordered("apple", 10)).await,
        vec![10001],
        "deleted keys 9001..10000 must hide their prefix apple rows at the budget"
    );
    assert_eq!(
        query_ids(&ctx, &exact_ordered("apple", 10)).await,
        vec![10001]
    );

    // One more raw tombstone pushes the raw touched union to 10,001, which
    // exceeds MAX_TOUCHED_KEYS even though the visible tail is only ~9,000
    // rows; the query must fall back to exact visible rows.
    table
        .execute_upsert(cdc_batch(&[(10001, "apple", "delete")]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);
    assert_eq!(
        query_ids(&ctx, &ordered("banana", 10_000)).await,
        bananas,
        "over-budget fallback must still return every current banana row"
    );
    assert_eq!(
        query_ids(&ctx, &exact_ordered("banana", 10_000)).await,
        bananas
    );
    assert!(
        query_ids(&ctx, &ordered("apple", 10)).await.is_empty(),
        "10,001 raw touched keys including tombstones must fall back and hide all apple rows"
    );
    assert!(
        query_ids(&ctx, &exact_ordered("apple", 10))
            .await
            .is_empty()
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_healthy_and_pending_cdc_buckets_ordered_hybrid_matches_exact() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_tail_hybrid_mixed";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, &str, &str)> = (1u64..61)
        .map(|id| {
            let body = match id % 3 {
                0 => "apple banana apple",
                1 => "banana bread",
                _ => "apple apple",
            };
            (id, body, "insert")
        })
        .collect();
    table.execute_upsert(cdc_batch(&base_rows)).await.unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap()
            > 0
    );
    assert_eq!(split_count(table_name), 4);

    // One CDC tail batch touches at most three of the four buckets: key 1 is
    // updated to a new term, key 2 is deleted (tombstone only), and key 500 is
    // inserted.  At least one bucket stays a healthy CDC exact-cover split.
    table
        .execute_upsert(cdc_batch(&[
            (1, "cherry tart", "update"),
            (2, "banana bread", "delete"),
            (500, "apple banana apple", "insert"),
        ]))
        .await
        .unwrap();
    let active_buckets = |files: Vec<String>| {
        let mut counts = std::collections::BTreeMap::new();
        for file in files {
            let bucket = lakesoul_io::helpers::extract_hash_bucket_id(&file)
                .expect("hash bucket id");
            *counts.entry(bucket).or_insert(0usize) += 1;
        }
        counts
    };
    let after_tail = active_buckets(
        client
            .get_data_files_by_table_name(table_name, "default")
            .await
            .unwrap(),
    );
    assert!(
        after_tail.values().any(|count| *count == 1),
        "at least one CDC bucket must stay healthy: {after_tail:?}"
    );
    assert!(
        after_tail.values().any(|count| *count > 1),
        "the CDC tail must leave at least one bucket pending: {after_tail:?}"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let wide_ordered = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 200"
        )
    };
    let wide_exact = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 200"
        )
    };

    for term in ["apple banana", "apple", "banana", "cherry"] {
        assert_eq!(
            query_ids(&ctx, &ordered(term, 200)).await,
            query_ids(&ctx, &exact_ordered(term, 200)).await,
            "mixed healthy+pending CDC ordered hybrid must match exact rows for '{term}'"
        );
        assert_eq!(
            query_id_bodies(&ctx, &wide_ordered(term)).await,
            query_id_bodies(&ctx, &wide_exact(term)).await,
            "mixed healthy+pending CDC wide hybrid must match exact current bodies for '{term}'"
        );
    }
    assert_eq!(
        query_ids(&ctx, &ordered("cherry", 20)).await,
        vec![1],
        "the CDC tail update must expose the new cherry term exactly once"
    );
    assert!(
        query_ids(&ctx, &ordered("banana", 200))
            .await
            .contains(&500),
        "the CDC tail insert must be visible in the mixed hybrid"
    );
    assert!(
        !query_id_bodies(&ctx, &wide_ordered("cherry"))
            .await
            .iter()
            .any(|(id, _)| *id == 2),
        "the deleted CDC key must not appear through the prefix or tail"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_healthy_and_pending_buckets_tail_hybrid_matches_exact_ranking() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_hybrid_mixed";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, &str)> = (1u64..61)
        .map(|id| {
            let body = match id % 3 {
                0 => "apple banana apple",
                1 => "banana bread",
                _ => "apple apple",
            };
            (id, body)
        })
        .collect();
    table.execute_upsert(batch(&base_rows)).await.unwrap();

    let build_pending = |table_info: lakesoul_metadata_proto::entity::TableInfo,
                         partition_desc: String| {
        let client = Arc::clone(&client);
        async move {
            crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
                client,
                table_info,
                Default::default(),
                "body".to_string(),
                partition_desc,
            )
            .await
            .unwrap()
        }
    };
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(
        split_count(table_name),
        4,
        "base build covers all four buckets"
    );

    // Catch up one round as a delta split: every bucket now has a two-split
    // prefix (base + round one) and is healthy.
    let round_one: Vec<(u64, &str)> = (100u64..140)
        .map(|id| {
            let body = if id % 2 == 0 {
                "banana apple apple"
            } else {
                "apple banana"
            };
            (id, body)
        })
        .collect();
    table.execute_upsert(batch(&round_one)).await.unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(
        split_count(table_name),
        8,
        "each bucket has a base and a delta prefix split"
    );
    let active_buckets = |files: Vec<String>| {
        let mut counts = std::collections::BTreeMap::new();
        for file in files {
            let bucket = lakesoul_io::helpers::extract_hash_bucket_id(&file)
                .expect("hash bucket id");
            *counts.entry(bucket).or_insert(0usize) += 1;
        }
        counts
    };
    let before_tail = active_buckets(
        client
            .get_data_files_by_table_name(table_name, "default")
            .await
            .unwrap(),
    );
    assert_eq!(
        before_tail.values().copied().collect::<Vec<_>>(),
        vec![2, 2, 2, 2],
        "each bucket has one base and one round-one data file"
    );

    // Only one bucket lags: append a single new key, so one bucket gets an
    // unindexed tail while the other three remain fully covered and healthy.
    table
        .execute_upsert(batch(&[(500, "apple banana apple")]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        8,
        "deferred tail append must not build an index split"
    );
    let after_tail = active_buckets(
        client
            .get_data_files_by_table_name(table_name, "default")
            .await
            .unwrap(),
    );
    let mut per_bucket: Vec<usize> = after_tail.values().copied().collect();
    per_bucket.sort_unstable();
    assert_eq!(
        per_bucket,
        vec![2, 2, 2, 3],
        "exactly one bucket has a pending tail; the other three stay healthy"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let hybrid_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    for (term, k) in [("apple banana", 4), ("apple", 3), ("banana", 4)] {
        let hybrid = query_ids_in_order(&ctx, &hybrid_ordered(term, k)).await;
        let exact = query_ids_in_order(&ctx, &exact_ordered(term, k)).await;
        assert_eq!(
            hybrid, exact,
            "mixed healthy+pending hybrid must match exact global ranking for '{term}' limit {k}"
        );
    }
    assert!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'apple banana') order by id limit 200"
            )
        )
        .await
        .contains(&500),
        "the only row of the pending tail must be returned by the hybrid"
    );
    let wide_sql = |term: &str, limit: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {limit}"
        )
    };
    let wide_exact_sql = |term: &str, limit: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {limit}"
        )
    };
    assert_eq!(
        query_id_bodies(&ctx, &wide_sql("apple banana", 200)).await,
        query_id_bodies(&ctx, &wide_exact_sql("apple banana", 200)).await,
        "wide mixed healthy+pending hybrid must match exact current rows/bodies"
    );

    // An update touching indexed rows from healthy buckets turns their new
    // data files into tails as well.  Every participant stays index-only, so
    // the touched-set path must exclude those PKs inside each bucket's prefix
    // collector (including the already-pending bucket), hide every old
    // version, and return the current visible match set.
    table
        .execute_upsert(batch(&[
            (1, "cherry"),
            (2, "cherry"),
            (3, "cherry"),
            (4, "cherry"),
            (5, "cherry"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 8);
    let full_set = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') order by id limit 200"
        )
    };
    let exact_set = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 200"
        )
    };
    for term in ["apple banana", "apple", "banana", "cherry"] {
        let hybrid = query_ids(&ctx, &full_set(term)).await;
        let exact = query_ids(&ctx, &exact_set(term)).await;
        assert_eq!(
            hybrid, exact,
            "touched-set mixed-bucket hybrid match set must equal exact visible rows for '{term}'"
        );
    }
    for term in ["apple", "banana"] {
        let ids = query_ids(&ctx, &full_set(term)).await;
        assert!(
            (1..=5).all(|id| !ids.contains(&id)),
            "updated rows must be hidden under their new text"
        );
    }
    assert_eq!(
        query_ids_in_order(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'cherry') \
                 order by text_score(body, 'cherry') desc limit 10"
            ),
        )
        .await,
        vec![1, 2, 3, 4, 5],
        "updated rows across healthy and pending buckets must be returned once in PK order on a tie"
    );
    assert_eq!(
        query_id_bodies(&ctx, &wide_sql("cherry", 10)).await,
        vec![
            (1, "cherry".to_string()),
            (2, "cherry".to_string()),
            (3, "cherry".to_string()),
            (4, "cherry".to_string()),
            (5, "cherry".to_string()),
        ],
        "wide mixed touched-set hybrid must expose every updated body once"
    );
    assert_eq!(
        query_id_bodies(&ctx, &wide_sql("apple banana", 200)).await,
        query_id_bodies(&ctx, &wide_exact_sql("apple banana", 200)).await,
        "wide mixed touched-set hybrid must match exact current rows/bodies"
    );

    // Catching up the tail restores full coverage; the indexed match set must
    // equal the exact visible rows.
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc).await > 0);
    for term in ["apple banana", "apple", "banana"] {
        let indexed = query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') order by id limit 40"
            ),
        )
        .await;
        let exact = query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') and id >= 1 \
                 order by id limit 40"
            ),
        )
        .await;
        assert_eq!(
            indexed, exact,
            "caught-up mixed-bucket index match set must equal exact rows for '{term}'"
        );
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_bucket_append_only_tail_hybrid_matches_exact_ranking() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_tail_hybrid_multi";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, &str)> = (1u64..41)
        .map(|id| {
            let body = match id % 4 {
                0 => "apple banana apple",
                1 => "banana bread",
                2 => "apple apple",
                _ => "banana banana cherry",
            };
            (id, body)
        })
        .collect();
    table.execute_upsert(batch(&base_rows)).await.unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert!(built > 0);
    assert_eq!(
        split_count(table_name),
        4,
        "each of the four hash buckets must have a base index split"
    );

    // Enough new keys across every hash bucket that each bucket's append-only
    // tail is non-empty, so all buckets take the prefix+tail hybrid.
    let mut tail_rows = Vec::new();
    for id in 100u64..180 {
        let body = match id % 4 {
            0 => "apple apple apple",
            1 => "banana apple",
            2 => "apple",
            _ => "banana banana banana",
        };
        tail_rows.push((id, body));
    }
    table.execute_upsert(batch(&tail_rows)).await.unwrap();
    assert_eq!(
        split_count(table_name),
        4,
        "deferred tail append must not add index splits"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    // Every bucket has a single exact-cover base split, so all four pending
    // prefixes join the pre-scored index-only path; only the tail rows are
    // read as full rows and rescored against the shared statistics.
    for (term, k) in [("apple banana", 3), ("apple", 2), ("banana", 4)] {
        let hybrid = query_ids_in_order(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') \
                 order by text_score(body, '{term}') desc limit {k}"
            ),
        )
        .await;
        let exact = query_ids_in_order(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, '{term}') and id >= 1 \
                 order by text_score(body, '{term}') desc limit {k}"
            ),
        )
        .await;
        assert_eq!(
            hybrid, exact,
            "multi-bucket append-only hybrid must match exact global ranking for '{term}' limit {k}"
        );
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_unbuilt_explicit_query_uses_exact_fallback() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_unbuilt_explicit";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[
            (1, "apple pie"),
            (2, "apple tart"),
            (3, "banana bread"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 0, "deferred write builds no index");

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    // Phrase and boolean syntax are not plain ORs: the exact fallback must use
    // the same query semantics, not just token matching.
    let phrase = format!(
        r#"select id from {base} where text_match(body, '"apple pie"')
         order by text_score(body, '"apple pie"') desc limit 10"#
    );
    assert_eq!(query_ids_in_order(&ctx, &phrase).await, vec![1]);
    let phrase_tart = format!(
        r#"select id from {base} where text_match(body, '"apple tart"')
         order by text_score(body, '"apple tart"') desc limit 10"#
    );
    assert_eq!(query_ids_in_order(&ctx, &phrase_tart).await, vec![2]);
    let boolean = format!(
        "select id from {base} where text_match(body, 'apple OR banana') \
         order by id limit 10"
    );
    assert_eq!(query_ids(&ctx, &boolean).await, vec![1, 2, 3]);
    let scored = format!(
        r#"select id, text_score(body, '"apple pie"') as score from {base}
         where text_match(body, '"apple pie"') order by score desc limit 10"#
    );
    let rows = query_id_scores(&ctx, &scored).await;
    assert_eq!(
        rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1],
        "explicit-syntax fallback must project scores in ranking order"
    );
    assert!(rows[0].1.is_finite() && rows[0].1 > 0.0);

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partitions[0].partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0);
    assert_eq!(
        query_ids_in_order(&ctx, &phrase).await,
        vec![1],
        "indexed phrase query must agree with the exact fallback"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &phrase_tart).await,
        vec![2],
        "indexed phrase query must agree with the exact fallback"
    );
    assert_eq!(query_ids(&ctx, &boolean).await, vec![1, 2, 3]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analyzer_config_change_rebuilds_and_falls_back_until_rebuilt() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_analyzer_change";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(built > 0, "initial analyzer config must build the shard");

    let base = format!("\"lakesoul\".default.{table_name}");
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    let ctx_before =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    assert_eq!(query_ids(&ctx_before, &sql).await, vec![1]);

    // Change only the analyzer; data files and partition version stay the same.
    let mut new_configs = text_configs();
    new_configs[0].params.tokenizer = "default".to_string();
    let mut properties: serde_json::Value =
        serde_json::from_str(&table_info.properties).unwrap();
    properties["text_index_columns"] = serde_json::Value::String(
        crate::text_index::text_index_columns_to_json(&new_configs),
    );
    client
        .update_table_properties(&table_info.table_id, &properties.to_string())
        .await
        .unwrap();

    // Until maintenance rebuilds, the header no longer matches the table
    // configuration.  Neither path may use the stale tokenizer: a score
    // query falls back to exact scoring of visible rows under the current
    // analyzer, and a filter-only query falls back to an exact scan.
    let ctx_changed =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    assert_eq!(
        query_ids_in_order(&ctx_changed, &sql).await,
        vec![1],
        "score query must fall back to the current analyzer while the index is stale"
    );
    let unordered =
        format!("select id from {base} where text_match(body, 'apple') limit 10");
    assert_eq!(
        query_ids(&ctx_changed, &unordered).await,
        vec![1],
        "filter-only query must still work while the stale analyzer is rebuilt"
    );

    // Every active file is already covered and the version did not change,
    // yet the fresh table view must rebuild the shard with the new analyzer.
    let changed_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("changed table info");
    let rebuilt =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            changed_info.clone(),
            Default::default(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(
        rebuilt > 0,
        "an analyzer change must rebuild an already covered shard"
    );
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("rebuilt commit");
    let header: lakesoul_text::TextIndexConfig =
        serde_json::from_slice(&view.header).unwrap();
    assert_eq!(header.tokenizer, "default");
    assert_eq!(
        view.segments.len(),
        1,
        "full rebuild must publish one split"
    );

    let again =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            changed_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert_eq!(again, 0, "a rebuilt shard must be covered again");

    let ctx_after =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    assert_eq!(query_ids(&ctx_after, &sql).await, vec![1]);
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_bucket_scores_share_global_bm25_statistics() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let probe_name = "text_search_global_probe";
    let table_name = "text_search_global_stats";
    let _ = client.drop_table(probe_name, "default").await;
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(probe_name);
    clean_table_dir(table_name);

    // Discover the persisted bucket of a few primary keys with a probe table.
    // The row contents are only needed once the bucket assignment is known, so
    // that the corpus has exactly two docs in one bucket and five in the other.
    let probe_builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("2");
    create_table_with_text_index_mode(
        client.clone(),
        probe_name,
        probe_builder.build(),
        &[],
        None,
    )
    .await
    .unwrap();
    let mut buckets: std::collections::HashMap<u32, Vec<u64>> =
        std::collections::HashMap::new();
    let mut seen_files: std::collections::HashSet<String> =
        std::collections::HashSet::new();
    for id in 1..=16u64 {
        LakeSoulTable::for_name(probe_name)
            .await
            .unwrap()
            .execute_upsert(batch(&[(id, "placeholder")]))
            .await
            .unwrap();
        let files = client
            .get_data_files_by_table_name(probe_name, "default")
            .await
            .unwrap();
        let new_file = files
            .iter()
            .find(|path| !seen_files.contains(*path))
            .expect("each single-row upsert writes a new data file")
            .clone();
        seen_files.extend(files.iter().cloned());
        let bucket = lakesoul_io::helpers::extract_hash_bucket_id(&new_file)
            .expect("bucket id in data file name");
        buckets.entry(bucket).or_default().push(id);
        if buckets.values().any(|ids| ids.len() >= 5)
            && buckets.values().any(|ids| ids.len() >= 2)
        {
            break;
        }
    }
    let _ = client.drop_table(probe_name, "default").await;
    clean_table_dir(probe_name);

    let mut ordered: Vec<(u32, Vec<u64>)> = buckets
        .into_iter()
        .filter(|(_, ids)| !ids.is_empty())
        .collect();
    ordered.sort_by_key(|(bucket, _)| *bucket);
    assert_eq!(
        ordered.len(),
        2,
        "two buckets must be populated: {ordered:?}"
    );
    let (small_bucket, large_bucket) = if ordered[0].1.len() < ordered[1].1.len() {
        (&ordered[0].1, &ordered[1].1)
    } else {
        (&ordered[1].1, &ordered[0].1)
    };
    assert!(
        small_bucket.len() >= 2 && large_bucket.len() >= 5,
        "probe did not populate both buckets: {ordered:?}"
    );
    let a_ids = &small_bucket[..2];
    let b_ids = &large_bucket[..5];

    // Bucket A: one matching short doc and one unrelated doc.  Locally the
    // `apple` IDF is high (`df/N = 1/2`), so the A doc wins the merged order.
    // Bucket B: five docs matching both query terms; their local `df/N = 1`
    // makes each term nearly worthless locally.
    let mut rows: Vec<(u64, &str)> = vec![(a_ids[0], "apple"), (a_ids[1], "cherry")];
    rows.extend(b_ids.iter().map(|id| (*id, "banana apple")));

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("2");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&rows))
        .await
        .unwrap();

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partitions[0].partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(
        built >= 2,
        "both buckets must have text shards, built {built}"
    );
    // Global statistics: N=7, df(apple)=6, df(banana)=5.  The short A doc
    // scores about 0.250 while each B doc scores about 0.545, so the global
    // top-1 comes from bucket B.  With local statistics the A doc scores 0.693
    // and each B doc 0.174, so the old path would return the A doc.
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let top = query_ids_in_order(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'apple banana') \
             order by text_score(body, 'apple banana') desc limit 1"
        ),
    )
    .await;
    assert_eq!(top.len(), 1, "expected one top row");
    assert!(
        b_ids.contains(&top[0]),
        "global BM25 statistics must rank a bucket-B doc first, got {top:?} (B={b_ids:?}, A={a_ids:?})"
    );
    // The two top rows must both come from bucket B: a local-scored merge
    // would put the bucket-A doc in the top two.
    let top_two = query_ids_in_order(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'apple banana') \
             order by text_score(body, 'apple banana') desc limit 2"
        ),
    )
    .await;
    assert!(
        top_two.len() == 2 && top_two.iter().all(|id| b_ids.contains(id)),
        "global top-2 must come from bucket B, got {top_two:?} (B={b_ids:?}, A={a_ids:?})"
    );
    // A plain filter without score ordering/projection does not need global
    // statistics and must still return every matching row across both buckets.
    let filter_only = query_ids(
        &ctx,
        &format!("select id from {base} where text_match(body, 'apple')"),
    )
    .await;
    assert_eq!(
        filter_only.len(),
        6,
        "multi-bucket filter-only query must return all six matching rows: {filter_only:?}"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_text_score_is_projectable_with_text_match() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_score_projection";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[
            (1, "apple apple apple"),
            (2, "apple banana"),
            (3, "banana split"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");

    // The score can be projected next to the predicate and the relevance
    // sort; higher term frequency ranks first.
    let sql = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {sql}")).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec"),
        "plan must use the text-index exec:\n{explain}"
    );
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let scores = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), scores.value(row)));
        }
    }
    assert_eq!(
        rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1, 2],
        "{rows:?}"
    );
    assert!(rows[0].1 > rows[1].1, "score order: {rows:?}");
    assert!(rows[0].1 > 0.0 && rows[1].1 > 0.0, "{rows:?}");

    // Ordering by the projected alias must produce the same ranking.
    let sql = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') order by score desc limit 10"
    );
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    let mut alias_rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let scores = batch
            .column(1)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            alias_rows.push((ids.value(row), scores.value(row)));
        }
    }
    assert_eq!(alias_rows, rows, "alias ordering must match");

    // Without a relevance sort the score is still projectable.
    let sql = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') limit 10"
    );
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {sql}")).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec"),
        "no-sort plan must use the text-index exec:\n{explain}"
    );
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    let rows_without_sort: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows_without_sort, 2, "both matches: {batches:?}");

    // `select *` must not expose the internal score column.
    let sql = format!("select * from {base} where text_match(body, 'apple') limit 1");
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    assert_eq!(
        batches[0].schema().fields().len(),
        2,
        "internal score column leaked: {:?}",
        batches[0].schema()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_text_search_cdc_builds_visible_proof_across_multiple_files() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_sql_cdc_visible";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();

    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert!(split_count(table_name) > 0, "text index was not built");

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![1]);

    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("text index commit");
    assert_eq!(view.segments.len(), 1);
    assert!(
        view.segments[0].cdc_visibility_complete,
        "CDC build must mark the split CDC-visible"
    );
    assert_eq!(
        view.segments[0].cdc_change_column.as_deref(),
        Some("op"),
        "CDC split must record the change column it was built with"
    );
    assert!(
        view.segments[0].covers_exactly_for(&files, Some("op")),
        "CDC split must cover all active files with matching CDC identity"
    );

    // Separate CDC writes: update row 1, delete row 2 (tombstone keeps the
    // old body), insert row 3. Active files grow to four.
    table
        .execute_upsert(cdc_batch(&[(1, "cherry tart", "update")]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_batch(&[(2, "banana bread", "delete")]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_batch(&[(3, "apple banana bread", "insert")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(
        files.len() >= 4,
        "CDC writes must leave multiple active data files: {files:?}"
    );
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("text index commit");
    assert_eq!(
        view.segments.len(),
        2,
        "CDC writes append one mutation-backed delta to the base split"
    );
    let base_split = &view.segments[0];
    assert!(base_split.cdc_visibility_complete);
    assert!(!base_split.cdc_delta);
    assert_eq!(base_split.cdc_change_column.as_deref(), Some("op"));
    let delta_split = &view.segments[1];
    assert!(!delta_split.cdc_visibility_complete);
    assert!(delta_split.cdc_delta);
    assert_eq!(delta_split.cdc_change_column.as_deref(), Some("op"));
    assert_eq!(
        delta_split.birth_version, view.version,
        "delta split must be born at the commit revision"
    );
    assert!(
        view.mutation_head.is_some() && view.mutation_records > 0,
        "delta commit must publish the mutation chain"
    );
    assert!(
        lakesoul_text::text_cdc_incremental_ready(
            &view.segments,
            &files,
            Some("op"),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "base plus mutation-backed delta must cover every active file"
    );

    for (term, expected) in [
        ("apple", vec![3]),
        ("cherry", vec![1]),
        ("banana", vec![3]),
        ("tart", vec![1]),
        ("pie", vec![]),
    ] {
        let sql = format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        );
        assert_eq!(
            query_ids_in_order(&ctx, &sql).await,
            expected,
            "unexpected matches for '{term}'"
        );
        // The verified (non-ordered) path must agree with the ordered path.
        let sql =
            format!("select id from {base} where text_match(body, '{term}') limit 10");
        let mut ids = query_ids(&ctx, &sql).await;
        ids.sort_unstable();
        let mut expected_sorted = expected.clone();
        expected_sorted.sort_unstable();
        assert_eq!(ids, expected_sorted, "verified path mismatch for '{term}'");
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Collect `(id, dt)` pairs preserving result order.
async fn query_ids_and_partitions(
    ctx: &Arc<SessionContext>,
    sql: &str,
) -> Vec<(u64, String)> {
    let df = ctx.sql(sql).await.unwrap();
    let batches = df.collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("id column");
        let partitions = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("dt column");
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), partitions.value(row).to_string()));
        }
    }
    rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_text_search_cdc_partitioned_table_materializes_and_filters() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_sql_cdc_partitioned";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_partitioned_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_range_partitions(vec!["dt".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();

    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_partitioned_batch(&[
            (1, "apple pie", "insert", "2026-01-01"),
            (2, "banana bread", "insert", "2026-01-01"),
            (3, "apple tart", "insert", "2026-01-02"),
            (4, "cherry cake", "insert", "2026-01-02"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let search_sql = |term: &str, filter: &str| {
        format!(
            "select id, dt from {base} where {filter}text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };

    // A partitioned text scan must materialise `dt` from the partition value
    // instead of failing above the scan with "Unable to get field named dt".
    assert_eq!(
        query_ids_and_partitions(&ctx, &search_sql("apple", "")).await,
        vec![(1, "2026-01-01".to_string()), (3, "2026-01-02".to_string())]
    );
    // A partition predicate prunes to one partition and still returns `dt`.
    // It was pushed into the scan, so it keeps the index candidate path: all
    // rows of the surviving files already satisfy the partition predicate.
    let partition_query = search_sql("apple", "dt = '2026-01-02' and ");
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {partition_query}")).await;
    assert!(
        explain.contains("Int64(10), Boolean(true), Boolean(false))"),
        "a pushed partition filter must not force an exact scan:\n{explain}"
    );
    assert_eq!(
        query_ids_and_partitions(&ctx, &partition_query).await,
        vec![(3, "2026-01-02".to_string())]
    );
    // Projecting only `id` must not require `dt` in the output, even though
    // the partition predicate is evaluated above the scan.
    assert_eq!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where dt = '2026-01-02' and \
                 text_match(body, 'apple') \
                 order by text_score(body, 'apple') desc limit 10"
            ),
        )
        .await,
        vec![3]
    );

    // Update in one partition, delete in the other, then move row 2 across
    // partitions the way a CDC stream does (delete old partition + insert new).
    table
        .execute_upsert(cdc_partitioned_batch(&[(
            1,
            "banana split",
            "update",
            "2026-01-01",
        )]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_partitioned_batch(&[(
            3,
            "apple tart",
            "delete",
            "2026-01-02",
        )]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_partitioned_batch(&[(
            2,
            "banana bread",
            "delete",
            "2026-01-01",
        )]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_partitioned_batch(&[(
            2,
            "apple strudel",
            "insert",
            "2026-01-02",
        )]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    assert_eq!(
        query_ids_and_partitions(&ctx, &search_sql("apple", "")).await,
        vec![(2, "2026-01-02".to_string())]
    );
    assert_eq!(
        query_ids_and_partitions(&ctx, &search_sql("banana", "")).await,
        vec![(1, "2026-01-01".to_string())]
    );
    assert!(
        query_ids_and_partitions(&ctx, &search_sql("tart", ""))
            .await
            .is_empty(),
        "deleted row 3 must disappear from its partition"
    );
    assert_eq!(
        query_ids_and_partitions(&ctx, &search_sql("banana", "dt = '2026-01-01' and "),)
            .await,
        vec![(1, "2026-01-01".to_string())]
    );

    // Delete every remaining row of partition 2026-01-02, then bring it back.
    table
        .execute_upsert(cdc_partitioned_batch(&[
            (2, "apple strudel", "delete", "2026-01-02"),
            (4, "cherry cake", "delete", "2026-01-02"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert!(
        query_ids_and_partitions(&ctx, &search_sql("apple", ""))
            .await
            .is_empty(),
        "an all-deleted partition must not serve stale text rows"
    );
    assert_eq!(
        query_ids_and_partitions(&ctx, &search_sql("banana", "")).await,
        vec![(1, "2026-01-01".to_string())]
    );
    table
        .execute_upsert(cdc_partitioned_batch(&[(
            5,
            "apple crumble",
            "insert",
            "2026-01-02",
        )]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(
        query_ids_and_partitions(&ctx, &search_sql("apple", "")).await,
        vec![(5, "2026-01-02".to_string())]
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// CDC text maintenance is partition-scoped: each range partition builds its
/// own base/delta chain and mutation sidecars, and a pending round in one
/// partition neither blocks nor leaks into another partition's index state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_partitioned_incremental_deltas_and_health_are_partition_scoped() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_partitioned_incremental";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_partitioned_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_range_partitions(vec!["dt".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_partitioned_batch(&[
            (1, "apple one", "insert", "2026-01-01"),
            (2, "banana one", "insert", "2026-01-01"),
            (3, "apple two", "insert", "2026-01-02"),
            (4, "cherry two", "insert", "2026-01-02"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let partition_files =
        |partitions: &[lakesoul_metadata_proto::entity::PartitionInfo]| {
            let client = Arc::clone(&client);
            let partitions = partitions.to_vec();
            async move {
                let mut by_desc = std::collections::BTreeMap::new();
                for partition in partitions {
                    let files = client
                        .get_data_files_of_single_partition(&partition)
                        .await
                        .unwrap();
                    by_desc.insert(partition.partition_desc.clone(), files);
                }
                by_desc
            }
        };
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    assert_eq!(partitions.len(), 2, "fixture must have two partitions");
    let base_files = partition_files(&partitions).await;
    for (desc, files) in &base_files {
        let prefix = shard_index_prefix(files, IndexKind::Text, "body");
        let view = catalog.resolve(&prefix).await.unwrap().unwrap();
        assert_eq!(view.segments.len(), 1, "partition {desc} base split");
        assert!(view.mutation_head.is_none() && view.mutation_records == 0);
    }
    for partition in &partitions {
        let health = crate::index_maintenance::text_target_health(
            client.as_ref(),
            &table_info,
            "body",
            &partition.partition_desc,
        )
        .await
        .unwrap();
        assert!(
            health.is_caught_up() && health.active_shards == 1,
            "base partition must be independently caught up: {health:?}"
        );
    }

    // Round 1 is caught up: both partitions append a mutation-backed delta.
    table
        .execute_upsert(cdc_partitioned_batch(&[
            (1, "apricot one", "update", "2026-01-01"),
            (2, "banana one", "delete", "2026-01-01"),
            (5, "apple five", "insert", "2026-01-02"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let after_round1 = partition_files(&partitions).await;
    for (desc, files) in &after_round1 {
        let prefix = shard_index_prefix(files, IndexKind::Text, "body");
        let view = catalog.resolve(&prefix).await.unwrap().unwrap();
        assert_eq!(
            view.segments.len(),
            2,
            "partition {desc} must have base + one delta split"
        );
        assert!(
            view.mutation_records > 0,
            "partition {desc} delta must publish its mutation chain"
        );
        assert!(
            lakesoul_text::text_cdc_incremental_ready(
                &view.segments,
                files,
                Some("op"),
                view.mutation_head.as_deref(),
                view.mutation_records,
                view.version,
            ),
            "partition {desc} incremental proof must cover its own active files"
        );
    }
    assert_eq!(
        mutation_sidecar_count(table_name),
        2,
        "one mutation sidecar per partition delta"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let ordered = |term: &str, k: usize| {
        format!(
            "select id, dt from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id, dt from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let ids_for = |term: &'static str| {
        let ctx = Arc::clone(&ctx);
        let ordered = ordered(term, 10);
        let exact_ordered = exact_ordered(term, 10);
        async move {
            let mut rows = query_ids_and_partitions(&ctx, &ordered).await;
            rows.sort();
            (rows, {
                let mut exact = query_ids_and_partitions(&ctx, &exact_ordered).await;
                exact.sort();
                exact
            })
        }
    };
    for term in ["apple", "apricot", "banana", "cherry", "elder", "peach"] {
        let (actual, exact) = ids_for(term).await;
        assert_eq!(
            actual, exact,
            "partitioned CDC incremental query differs from exact for '{term}'"
        );
    }
    assert_eq!(query_ids(&ctx, &format!("select id from {base} where text_match(body, 'apple') order by id limit 10")).await, vec![3, 5]);
    assert_eq!(query_ids(&ctx, &format!("select id from {base} where text_match(body, 'apricot') order by id limit 10")).await, vec![1]);
    assert!(query_ids(&ctx, &format!("select id from {base} where text_match(body, 'banana') order by id limit 10")).await.is_empty());

    // Round 2 stays pending.  Partitions disable the single-partition
    // prefix+tail hybrid, so the query must fall back exactly and still hide
    // all stale prefix rows in both partitions.
    table
        .execute_upsert(cdc_partitioned_batch(&[
            (1, "peach one", "update", "2026-01-01"),
            (6, "apple six", "insert", "2026-01-01"),
            (3, "elder three", "update", "2026-01-02"),
            (4, "cherry two", "delete", "2026-01-02"),
        ]))
        .await
        .unwrap();
    for term in ["apple", "apricot", "banana", "cherry", "elder", "peach"] {
        let (actual, exact) = ids_for(term).await;
        assert_eq!(
            actual, exact,
            "partitioned CDC pending-tail query differs from exact for '{term}'"
        );
    }
    assert_eq!(query_ids(&ctx, &format!("select id from {base} where text_match(body, 'apple') order by id limit 10")).await, vec![5, 6]);
    assert_eq!(query_ids(&ctx, &format!("select id from {base} where text_match(body, 'elder') order by id limit 10")).await, vec![3]);
    assert_eq!(query_ids(&ctx, &format!("select id from {base} where text_match(body, 'peach') order by id limit 10")).await, vec![1]);
    let pending_partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    for partition in &pending_partitions {
        let health = crate::index_maintenance::text_target_health(
            client.as_ref(),
            &table_info,
            "body",
            &partition.partition_desc,
        )
        .await
        .unwrap();
        assert!(
            !health.is_caught_up(),
            "partition {} must be pending after an uncovered write: {health:?}",
            partition.partition_desc
        );
    }

    assert!(catch_up_text_index(&client, table_name).await > 0);
    for term in ["apple", "apricot", "banana", "cherry", "elder", "peach"] {
        let (actual, exact) = ids_for(term).await;
        assert_eq!(actual, exact);
    }
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    for (desc, files) in partition_files(&partitions).await {
        let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
        let view = catalog.resolve(&prefix).await.unwrap().unwrap();
        assert!(
            lakesoul_text::text_cdc_incremental_ready(
                &view.segments,
                &files,
                Some("op"),
                view.mutation_head.as_deref(),
                view.mutation_records,
                view.version,
            ),
            "partition {desc} must remain query-ready after catch-up"
        );
    }
    for partition in &partitions {
        let health = crate::index_maintenance::text_target_health(
            client.as_ref(),
            &table_info,
            "body",
            &partition.partition_desc,
        )
        .await
        .unwrap();
        assert!(
            health.is_caught_up(),
            "caught-up partition {} must satisfy the health gate: {health:?}",
            partition.partition_desc
        );
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_text_index_is_deferred_only_and_worker_catches_up() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_default_deferred";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    // No `index_maintenance` option: the default is automatic deferred
    // maintenance, never a write-path build.
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        0,
        "a default table must not build its text index on the write path"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let sql = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    // Before the worker catches up, queries fall back to the exact scan.
    assert_eq!(query_ids_in_order(&ctx, &sql("apple")).await, vec![1]);

    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(built > 0, "the worker must build the pending default shard");
    assert_eq!(split_count(table_name), 1);
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {}", sql("apple"))).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec"),
        "the caught-up default table must use the text index:\n{explain}"
    );
    assert_eq!(query_ids_in_order(&ctx, &sql("apple")).await, vec![1]);

    // An upsert update is also deferred: the old split stays until the worker
    // catches up, and queries use the exact fallback meanwhile.
    table
        .execute_upsert(batch(&[(1, "cherry pie")]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        1,
        "an update must not rebuild the text index on the write path"
    );
    assert!(query_ids_in_order(&ctx, &sql("apple")).await.is_empty());
    assert_eq!(query_ids_in_order(&ctx, &sql("cherry")).await, vec![1]);

    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(built > 0, "the worker must catch up the deferred update");
    assert!(split_count(table_name) >= 2);
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {}", sql("cherry"))).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec"),
        "the caught-up update must use the text index:\n{explain}"
    );
    assert!(query_ids_in_order(&ctx, &sql("apple")).await.is_empty());
    assert_eq!(query_ids_in_order(&ctx, &sql("cherry")).await, vec![1]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_maintenance_off_opts_out_of_worker_catch_up() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_maintenance_off";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("off"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 0);

    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert_eq!(
        built, 0,
        "`off` must exclude the table from worker catch-up"
    );
    assert_eq!(split_count(table_name), 0);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![1]);
    assert_eq!(split_count(table_name), 0);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_create_table_accepts_deferred_off_and_rejects_other_maintenance() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let text_option =
        serde_json::json!([{"column": "body", "tokenizer": "jieba"}]).to_string();
    let create = |table_name: &str, maintenance: &str| {
        let location = std::env::current_dir()
            .unwrap()
            .join("default")
            .join(table_name)
            .display()
            .to_string();
        format!(
            "CREATE EXTERNAL TABLE \"lakesoul\".default.{table_name} (
                id BIGINT NOT NULL PRIMARY KEY,
                body STRING
             ) STORED AS LAKESOUL \
             LOCATION '{location}' \
             OPTIONS ('text_index_columns' '{text_option}', \
                      'hashBucketNum' '1', \
                      'index_maintenance' '{maintenance}')"
        )
    };

    let table_name = "text_search_sql_deferred_maintenance";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
    ctx.sql(&create(table_name, "deferred"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("deferred table must exist");
    let properties: serde_json::Value = serde_json::from_str(&info.properties).unwrap();
    assert_eq!(properties["index_maintenance"], "deferred");

    let bad_name = "text_search_sql_bad_maintenance";
    let _ = client.drop_table(bad_name, "default").await;
    clean_table_dir(bad_name);
    let err = ctx
        .sql(&create(bad_name, "bogus"))
        .await
        .expect_err("invalid index_maintenance must be rejected");
    assert!(
        err.to_string().contains("expects deferred or off"),
        "unexpected validation error: {err}"
    );
    assert!(
        client
            .get_table_info_by_table_name(bad_name, "default")
            .await
            .unwrap()
            .is_none(),
        "invalid option must not create metadata"
    );

    let off_name = "text_search_sql_off_maintenance";
    let _ = client.drop_table(off_name, "default").await;
    clean_table_dir(off_name);
    ctx.sql(&create(off_name, "off"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let info = client
        .get_table_info_by_table_name(off_name, "default")
        .await
        .unwrap()
        .expect("off table must exist");
    let properties: serde_json::Value = serde_json::from_str(&info.properties).unwrap();
    assert_eq!(properties["index_maintenance"], "off");

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
    let _ = client.drop_table(off_name, "default").await;
    clean_table_dir(off_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_cdc_text_index_catches_up_incrementally_once() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_deferred";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();

    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        0,
        "deferred write must not build the CDC text index before the worker runs"
    );

    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(built > 0, "pending CDC shard was not built");
    assert_eq!(split_count(table_name), 1);

    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("text index commit");
    assert_eq!(view.segments.len(), 1);
    assert!(view.segments[0].cdc_visibility_complete);
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op"));
    assert!(view.segments[0].covers_exactly_for(&files, Some("op")));

    // Another maintenance pass sees the CDC proof and does no work.
    let again = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert_eq!(again, 0, "a CDC-ready shard must not be rebuilt again");

    // Update/delete/insert while deferred: no write-path index change.
    table
        .execute_upsert(cdc_batch(&[(1, "cherry tart", "update")]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_batch(&[(2, "banana bread", "delete")]))
        .await
        .unwrap();
    table
        .execute_upsert(cdc_batch(&[(3, "apple banana bread", "insert")]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);

    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(built > 0, "pending CDC update was not caught up");
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(files.len() >= 4);
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("text index commit");
    assert_eq!(
        view.segments.len(),
        2,
        "the deferred CDC catch-up appends one delta split"
    );
    assert!(view.segments[0].cdc_visibility_complete);
    assert!(view.segments[1].cdc_delta);
    assert!(view.mutation_head.is_some() && view.mutation_records > 0);
    assert!(
        lakesoul_text::text_cdc_incremental_ready(
            &view.segments,
            &files,
            Some("op"),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "base plus delta must prove coverage of every active file"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    for (term, expected) in [("apple", vec![3]), ("cherry", vec![1]), ("pie", vec![])] {
        let sql = format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        );
        assert_eq!(
            query_ids_in_order(&ctx, &sql).await,
            expected,
            "unexpected deferred CDC matches for '{term}'"
        );
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_cdc_all_delete_publishes_covered_empty_split() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_all_delete";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();

    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
        ]))
        .await
        .unwrap();
    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(built > 0);
    assert_eq!(split_count(table_name), 1);

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let mut files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");

    // Delete every visible row.  The incremental build has no indexable
    // documents, but it must still publish an empty CDC delta split so the
    // commit covers the new tombstone files, pending maintenance stops, and
    // the mutation chain hides the old base documents.
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "delete"),
            (2, "banana bread", "delete"),
        ]))
        .await
        .unwrap();
    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(
        built > 0,
        "all-delete CDC update must append an empty CDC delta"
    );
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("empty CDC split must be committed");
    assert_eq!(view.segments.len(), 2);
    assert_eq!(view.segments[0].num_docs, 2);
    assert_eq!(view.segments[1].num_docs, 0);
    assert!(view.segments[1].cdc_delta);
    assert!(!view.segments[1].cdc_visibility_complete);
    assert_eq!(view.segments[1].cdc_change_column.as_deref(), Some("op"));
    assert_eq!(
        view.segments[1].birth_version, view.version,
        "empty delta must be born at the commit revision"
    );
    let covered_files: Vec<String> = view
        .segments
        .iter()
        .flat_map(|split| split.data_files.iter().cloned())
        .collect();
    assert!(
        lakesoul_text::text_cdc_incremental_ready(
            &view.segments,
            &covered_files,
            Some("op"),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "empty CDC delta must record every active tombstone file"
    );
    assert_eq!(&covered_files, &files);

    let again = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert_eq!(
        again, 0,
        "a covered-empty CDC split must not be rebuilt on every maintenance pass"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    for sql in [
        format!(
            "select id from {base} where text_match(body, 'apple') \
             order by text_score(body, 'apple') desc limit 10"
        ),
        format!(
            "select id from {base} where text_match(body, 'banana') \
             order by text_score(body, 'banana') desc limit 10"
        ),
    ] {
        assert!(
            query_ids_in_order(&ctx, &sql).await.is_empty(),
            "deleted rows must not resurface through the empty CDC split"
        );
    }

    // A later insert recovers a normal visible split and the same proof.
    table
        .execute_upsert(cdc_batch(&[(3, "date tart", "insert")]))
        .await
        .unwrap();
    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(
        built > 0,
        "insert after all-delete must publish the recovered shard"
    );
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("recovered CDC split");
    // The delete-only delta produced no documents, but its mutation chain
    // marks every physical base document stale.  The next CDC catch-up sees
    // the stale ratio at 1.0 and consolidates into one clean full snapshot.
    assert_eq!(view.segments.len(), 1);
    assert_eq!(view.segments[0].num_docs, 1);
    assert!(view.segments[0].cdc_visibility_complete);
    assert!(!view.segments[0].cdc_delta);
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op"));
    assert_eq!(view.segments[0].birth_version, 1);
    assert!(
        view.segments[0].covers_exactly_for(&files, Some("op")),
        "consolidated snapshot must cover every active file, including tombstones"
    );
    assert_eq!(view.mutation_head, None);
    assert_eq!(view.mutation_records, 0);
    let sql = format!(
        "select id from {base} where text_match(body, 'date') \
         order by text_score(body, 'date') desc limit 10"
    );
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![3]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_proof_identity_invalidates_after_change_column_update() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_identity_change";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_two_ops_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        None,
    )
    .await
    .unwrap();

    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_two_ops_batch(&[
            (1, "apple pie", "insert", "insert"),
            (2, "banana bread", "insert", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let mut files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("initial CDC text commit");
    assert_eq!(view.segments.len(), 1);
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op"));
    assert!(view.segments[0].covers_exactly_for(&files, Some("op")));
    assert!(
        !view.segments[0].covers_exactly_for(&files, Some("op2")),
        "a split built with another change column must not satisfy the new CDC identity"
    );

    let probe_ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let probe_base = format!("\"lakesoul\".default.{table_name}");
    let probe_sql = format!("select id from {probe_base} where id = 2 order by id");
    assert_eq!(query_ids_in_order(&probe_ctx, &probe_sql).await, vec![2]);

    // Switch the table's CDC change column. The existing split's recorded
    // identity no longer matches, so the fast path must stop trusting it and
    // maintenance must rebuild the shard with the new column.
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let mut properties: serde_json::Value =
        serde_json::from_str(&table_info.properties).unwrap();
    properties["lakesoul_cdc_change_column"] =
        serde_json::Value::String("op2".to_string());
    client
        .update_table_properties(&table_info.table_id, &properties.to_string())
        .await
        .unwrap();

    // Until maintenance rebuilds, queries must fall back to the exact scan
    // instead of trusting the stale CDC proof, and must return the right rows.
    let base = format!("\"lakesoul\".default.{table_name}");
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    let ctx_before =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    assert_eq!(query_ids_in_order(&ctx_before, &sql).await, vec![1]);

    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(
        built > 0,
        "changing lakesoul_cdc_change_column must invalidate the old CDC proof"
    );
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("rebuilt CDC text commit");
    assert_eq!(view.segments.len(), 1);
    assert_eq!(
        view.segments[0].cdc_change_column.as_deref(),
        Some("op2"),
        "the rebuilt split must record the new change column"
    );
    assert!(!view.segments[0].covers_exactly_for(&files, Some("op")));
    assert!(view.segments[0].covers_exactly_for(&files, Some("op2")));
    assert!(
        view.mutation_head.is_none() && view.mutation_records == 0,
        "a CDC identity rebuild must clear the old mutation chain"
    );

    let again = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert_eq!(again, 0, "the rebuilt proof must satisfy maintenance");

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![1]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// A CDC change-column update changes which rows are visible, but the old
/// text split was built under the old change column. Candidate verification
/// can drop stale rows; it cannot recover a row the old build filtered out.
/// Queries must therefore stop trusting the stale CDC proof and read exact
/// visible rows until maintenance rebuilds the shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_cdc_proof_query_falls_back_to_exact_visible_rows() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_stale_cdc_proof";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_two_ops_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        None,
    )
    .await
    .unwrap();

    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_two_ops_batch(&[(
            1,
            "banana bread",
            "insert",
            "insert",
        )]))
        .await
        .unwrap();
    // Under the current change column (`op`) this delete hides row 1, so the
    // text index built from visible rows never indexes it.  The row's `op2`
    // value is still `insert`: switching the table to `op2` makes it visible
    // again with the new text.
    table
        .execute_upsert(cdc_two_ops_batch(&[(
            1,
            "apple strudel",
            "delete",
            "insert",
        )]))
        .await
        .unwrap();
    // Publish a split under `op`; it indexes only visible rows (zero here) and
    // records `op` as its CDC identity.
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let base = format!("\"lakesoul\".default.{table_name}");
    let sql = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    let ctx_initial =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    assert!(
        query_ids_in_order(&ctx_initial, &sql).await.is_empty(),
        "under `op` the deleted row must stay hidden"
    );

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let mut files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("worker CDC text commit under `op`");
    assert_eq!(
        view.segments[0].cdc_change_column.as_deref(),
        Some("op"),
        "the worker-built split records the `op` visibility identity"
    );
    assert_eq!(
        view.segments[0].num_docs, 0,
        "under `op` the deleted row is invisible, so the old split cannot contain it"
    );
    assert!(view.segments[0].covers_exactly_for(&files, Some("op")));
    assert!(
        !view.segments[0].covers_exactly_for(&files, Some("op2")),
        "the old CDC proof does not satisfy the new change column"
    );

    // Switch the change column to `op2`.  No data file changes, but row 1 is
    // now visible again; the old split does not contain it.
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let mut properties: serde_json::Value =
        serde_json::from_str(&table_info.properties).unwrap();
    properties["lakesoul_cdc_change_column"] =
        serde_json::Value::String("op2".to_string());
    client
        .update_table_properties(&table_info.table_id, &properties.to_string())
        .await
        .unwrap();

    let ctx_before =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    assert_eq!(
        query_ids_in_order(&ctx_before, &sql).await,
        vec![1],
        "ordered query must fall back to exact visible rows under the new CDC identity"
    );
    let filter_sql =
        format!("select id from {base} where text_match(body, 'apple') limit 10");
    assert_eq!(
        query_ids_in_order(&ctx_before, &filter_sql).await,
        vec![1],
        "filter-only query must fall back to the exact visible rows as well"
    );

    // Maintenance rebuilds the shard under `op2`; the rebuilt split indexes
    // the newly visible row and the pooled query path can use it again.
    let built = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .unwrap();
    assert!(
        built > 0,
        "the stale CDC proof must make the shard pending for maintenance"
    );
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("rebuilt CDC text commit under `op2`");
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op2"));
    assert!(view.segments[0].covers_exactly_for(&files, Some("op2")));

    let ctx_after =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    assert_eq!(query_ids_in_order(&ctx_after, &sql).await, vec![1]);
    assert_eq!(query_ids_in_order(&ctx_after, &filter_sql).await, vec![1]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_text_index_tracks_multi_round_tombstones_and_reinserts() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_incremental_rounds";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();

    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple apple apple", "insert"),
            (2, "banana bread", "insert"),
            (3, "apple juice", "insert"),
            (4, "cherry tart", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);

    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by id limit 50"
        )
    };
    let exact_filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 50"
        )
    };
    let wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by id limit 50"
        )
    };
    let exact_wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 50"
        )
    };

    // Round 1: delete key 1 (whose stale body would win BM25), update key 2,
    // insert key 5.  The delta split is born at revision 2 and the base split
    // stays untouched.
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple apple apple", "delete"),
            (2, "cherry crumble", "update"),
            (5, "apple scone", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("first incremental CDC commit");
    assert_eq!(view.segments.len(), 2);
    assert_eq!(view.segments[0].birth_version, 1);
    assert!(view.segments[0].cdc_visibility_complete);
    assert_eq!(
        view.segments[1].birth_version, view.version,
        "the delta split is born at its commit revision"
    );
    assert!(view.segments[1].cdc_delta);
    assert_eq!(view.mutation_records, 1);
    assert!(view.mutation_head.is_some());
    assert!(
        lakesoul_text::text_cdc_incremental_ready(
            &view.segments,
            &files,
            Some("op"),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "round 1 base plus delta must prove full coverage"
    );
    for term in [
        "apple", "banana", "bread", "cherry", "crumble", "juice", "scone", "tart",
    ] {
        assert_eq!(
            query_ids(&ctx, &filter(term)).await,
            query_ids(&ctx, &exact_filter(term)).await,
            "round 1 visible match set differs from the exact scan for '{term}'"
        );
    }
    assert_eq!(query_ids(&ctx, &filter("apple")).await, vec![3, 5]);
    assert_eq!(query_ids(&ctx, &filter("banana")).await, Vec::<u64>::new());
    assert_eq!(query_ids(&ctx, &filter("cherry")).await, vec![2, 4]);
    assert_eq!(query_ids(&ctx, &filter("crumble")).await, vec![2]);
    assert_eq!(query_ids(&ctx, &filter("scone")).await, vec![5]);
    assert_eq!(query_ids(&ctx, &filter("juice")).await, vec![3]);
    assert_eq!(query_ids(&ctx, &filter("tart")).await, vec![4]);

    // The stale base document for key 1 ("apple apple apple", the shortest
    // and highest-tf match) must be filtered before the per-split top-k, so
    // it cannot occupy the single limit slot.
    let top = query_ids_in_order(&ctx, &ordered("apple", 1)).await;
    assert_eq!(top.len(), 1, "top-1 must return one live row: {top:?}");
    assert_ne!(top[0], 1, "the deleted base row leaked through top-k");
    assert!(
        top[0] == 3 || top[0] == 5,
        "top-1 must be a live apple row: {top:?}"
    );
    assert_eq!(
        query_ids(&ctx, &filter("apple")).await,
        vec![3, 5],
        "filter-only path must hide the stale base apple rows"
    );
    for term in ["apple", "cherry"] {
        assert_eq!(
            query_id_bodies(&ctx, &wide(term)).await,
            query_id_bodies(&ctx, &exact_wide(term)).await,
            "round 1 wide rows differ from exact rows for '{term}'"
        );
    }

    // Round 2: empty key 3, delete key 2, update key 5 and re-insert key 1.
    // The re-insert shares its key with a stale base document, so the
    // mutation revision must invalidate the base copy while keeping the new
    // delta document visible exactly once.
    table
        .execute_upsert(cdc_batch(&[
            (3, "", "update"),
            (2, "cherry crumble", "delete"),
            (5, "banana muffin", "update"),
            (1, "apple reinsert", "insert"),
            (6, "date cake", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("second incremental CDC commit");
    assert_eq!(
        view.segments.len(),
        3,
        "two CDC rounds append two delta splits to the base"
    );
    assert_eq!(
        view.segments
            .iter()
            .map(|split| split.birth_version)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert!(view.segments[1].cdc_delta);
    assert!(view.segments[2].cdc_delta);
    assert_eq!(view.mutation_records, 2);
    assert!(view.mutation_head.is_some());
    assert_eq!(
        view.segments[2].birth_version, view.version,
        "the second delta split is born at its commit revision"
    );
    assert!(
        lakesoul_text::text_cdc_incremental_ready(
            &view.segments,
            &files,
            Some("op"),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "round 2 base plus both deltas must prove full coverage"
    );

    for term in [
        "apple", "banana", "bread", "cherry", "crumble", "juice", "scone", "tart",
        "date", "cake", "reinsert", "muffin",
    ] {
        assert_eq!(
            query_ids(&ctx, &filter(term)).await,
            query_ids(&ctx, &exact_filter(term)).await,
            "round 2 visible match set differs from the exact scan for '{term}'"
        );
    }
    assert_eq!(
        query_ids(&ctx, &filter("apple")).await,
        vec![1],
        "re-inserted key 1 is the only current apple row"
    );
    assert_eq!(
        query_ids(&ctx, &filter("banana")).await,
        vec![5],
        "key 5's second update hides its earlier apple scone text; deleted key 2 stays hidden"
    );
    assert_eq!(
        query_ids(&ctx, &filter("cherry")).await,
        vec![4],
        "key 2's cherry update was deleted in round 2"
    );
    for term in ["bread", "crumble", "juice", "scone", "pie"] {
        assert!(
            query_ids(&ctx, &filter(term)).await.is_empty(),
            "stale/deleted text resurfaced for '{term}'"
        );
    }
    assert_eq!(query_ids(&ctx, &filter("date")).await, vec![6]);
    assert_eq!(query_ids(&ctx, &filter("reinsert")).await, vec![1]);
    assert_eq!(query_ids(&ctx, &filter("tart")).await, vec![4]);

    // One current row per key, with the current body; stale base and delta
    // versions must not duplicate the re-inserted/deleted keys.
    assert_eq!(
        query_id_bodies(&ctx, &wide("apple")).await,
        vec![(1, "apple reinsert".to_string())]
    );
    assert_eq!(
        query_id_bodies(&ctx, &wide("banana")).await,
        vec![(5, "banana muffin".to_string())]
    );
    for term in ["apple", "banana", "cherry", "date", "tart"] {
        assert_eq!(
            query_id_bodies(&ctx, &wide(term)).await,
            query_id_bodies(&ctx, &exact_wide(term)).await,
            "round 2 wide rows differ from exact rows for '{term}'"
        );
    }
    assert_eq!(
        query_ids_in_order(&ctx, &ordered("apple", 10)).await,
        vec![1]
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered("banana", 10)).await,
        vec![5]
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered("cherry", 10)).await,
        vec![4]
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_text_index_tracks_negative_int64_primary_keys() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_incremental_i64";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_int64_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_int64_batch(&[
            (-5, "apple pie", "insert"),
            (-1, "banana bread", "insert"),
            (3, "cherry tart", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let mut files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");

    // Update one negative key, delete another, and insert a new negative key.
    // `u64` index/mutation keys must round-trip the signed primary key without
    // colliding or losing its sign.
    table
        .execute_upsert(cdc_int64_batch(&[
            (-5, "date cake", "update"),
            (-1, "banana bread", "delete"),
            (-2, "apple scone", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("signed-key incremental CDC commit");
    assert_eq!(view.segments.len(), 2);
    assert!(view.segments[1].cdc_delta);
    assert_eq!(view.segments[1].birth_version, view.version);
    assert!(view.mutation_head.is_some() && view.mutation_records > 0);
    assert!(
        lakesoul_text::text_cdc_incremental_ready(
            &view.segments,
            &files,
            Some("op"),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "signed-key base plus delta must prove full coverage"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id > -100 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by id limit 50"
        )
    };
    for term in [
        "apple", "banana", "bread", "cherry", "date", "cake", "pie", "tart",
    ] {
        let mut actual = query_ids_i64_in_order(&ctx, &ordered(term, 10)).await;
        actual.sort_unstable();
        let mut expected = query_ids_i64_in_order(&ctx, &exact_ordered(term, 10)).await;
        expected.sort_unstable();
        assert_eq!(
            actual, expected,
            "signed-key incremental match set differs from exact for '{term}'"
        );
    }
    let mut apple = query_ids_i64_in_order(&ctx, &ordered("apple", 10)).await;
    apple.sort_unstable();
    assert_eq!(
        apple,
        vec![-2],
        "the updated negative key is hidden; the new negative key is visible"
    );
    let mut date = query_ids_i64_in_order(&ctx, &ordered("date", 10)).await;
    date.sort_unstable();
    assert_eq!(date, vec![-5]);
    let mut cherry = query_ids_i64_in_order(&ctx, &ordered("cherry", 10)).await;
    cherry.sort_unstable();
    assert_eq!(cherry, vec![3]);
    assert!(
        query_ids_i64_in_order(&ctx, &ordered("banana", 10))
            .await
            .is_empty(),
        "the deleted negative key must not surface"
    );
    assert!(
        query_ids_i64_in_order(&ctx, &ordered("bread", 10))
            .await
            .is_empty(),
        "the deleted negative key's old text must not surface"
    );
    assert_eq!(
        query_id_bodies_i64(&ctx, &wide("apple")).await,
        vec![(-2, "apple scone".to_string())]
    );
    assert_eq!(
        query_id_bodies_i64(&ctx, &wide("date")).await,
        vec![(-5, "date cake".to_string())]
    );
    assert_eq!(
        query_id_bodies_i64(&ctx, &wide("cherry")).await,
        vec![(3, "cherry tart".to_string())]
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_multi_bucket_queries_match_exact() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_incremental_4b";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, String, &str)> = (1u64..=16)
        .map(|id| (id, format!("shared legacy old{id}"), "insert"))
        .collect();
    let base_rows: Vec<(u64, &str, &str)> = base_rows
        .iter()
        .map(|(id, body, op)| (*id, body.as_str(), *op))
        .collect();
    table.execute_upsert(cdc_batch(&base_rows)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let mut files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let bucket_files = |files: &[String]| {
        let mut buckets: std::collections::BTreeMap<u32, Vec<String>> =
            std::collections::BTreeMap::new();
        for file in files {
            let bucket = lakesoul_io::helpers::extract_hash_bucket_id(file)
                .expect("hash bucket id");
            buckets.entry(bucket).or_default().push(file.clone());
        }
        buckets
    };
    let base_buckets = bucket_files(&files);
    assert_eq!(
        base_buckets.len(),
        4,
        "the base rows must populate all four hash buckets"
    );
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let bucket_prefixes: std::collections::BTreeMap<u32, String> = base_buckets
        .iter()
        .map(|(bucket, bucket_files)| {
            (
                *bucket,
                shard_index_prefix(bucket_files, IndexKind::Text, "body"),
            )
        })
        .collect();
    for (bucket, prefix) in &bucket_prefixes {
        let view = catalog
            .resolve(prefix)
            .await
            .unwrap()
            .expect("base CDC split");
        assert_eq!(view.segments.len(), 1, "bucket {bucket} base");
    }

    // Update every odd key and delete every even key (tombstones keep the old
    // body), then insert two new keys.  Every base key is mutated, so the
    // shared "legacy" posting list contains only stale documents afterwards.
    let mut round: Vec<(u64, String, &str)> = Vec::new();
    for id in 1u64..=16 {
        if id % 2 == 1 {
            round.push((id, format!("shared current live{id}"), "update"));
        } else {
            round.push((id, format!("shared legacy old{id}"), "delete"));
        }
    }
    round.push((17, "shared fresh new17".to_string(), "insert"));
    round.push((18, "shared fresh new18".to_string(), "insert"));
    let round: Vec<(u64, &str, &str)> = round
        .iter()
        .map(|(id, body, op)| (*id, body.as_str(), *op))
        .collect();
    table.execute_upsert(cdc_batch(&round)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let after_buckets = bucket_files(&files);
    assert_eq!(after_buckets.len(), 4);
    for (bucket, prefix) in &bucket_prefixes {
        let bucket_files = after_buckets
            .get(bucket)
            .unwrap_or_else(|| panic!("bucket {bucket} has no active files"));
        let view = catalog
            .resolve(prefix)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("bucket {bucket} incremental commit"));
        assert_eq!(
            view.segments.len(),
            2,
            "bucket {bucket} must append one delta split"
        );
        assert_eq!(
            view.segments
                .iter()
                .map(|split| split.birth_version)
                .collect::<Vec<_>>(),
            vec![1, view.version],
            "bucket {bucket} birth revisions"
        );
        assert!(view.segments[1].cdc_delta);
        assert!(view.mutation_head.is_some());
        assert_eq!(view.mutation_records, 1);
        assert!(
            lakesoul_text::text_cdc_incremental_ready(
                &view.segments,
                bucket_files,
                Some("op"),
                view.mutation_head.as_deref(),
                view.mutation_records,
                view.version,
            ),
            "bucket {bucket} must prove incremental coverage"
        );
    }

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by id limit 50"
        )
    };
    let exact_filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 50"
        )
    };
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by id limit 50"
        )
    };
    let exact_wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 50"
        )
    };

    // All base documents are stale: no current row contains "legacy".
    for term in ["legacy", "current", "fresh", "shared"] {
        assert_eq!(
            query_ids(&ctx, &filter(term)).await,
            query_ids(&ctx, &exact_filter(term)).await,
            "multi-bucket match set differs from exact for '{term}'"
        );
    }
    assert!(
        query_ids(&ctx, &filter("legacy")).await.is_empty(),
        "stale base documents leaked from an incremental bucket"
    );
    let mut live_ids: Vec<u64> = (1u64..=15).filter(|id| id % 2 == 1).collect();
    live_ids.extend([17, 18]);
    assert_eq!(query_ids(&ctx, &filter("shared")).await, live_ids);
    assert_eq!(
        query_ids(&ctx, &filter("current")).await,
        (1u64..=15).filter(|id| id % 2 == 1).collect::<Vec<_>>()
    );
    assert_eq!(query_ids(&ctx, &filter("fresh")).await, vec![17, 18]);

    // The stale base documents for every key match "shared" as well; a small
    // top-k must still contain only live rows from all buckets.
    let top = query_ids_in_order(&ctx, &ordered("shared", 5)).await;
    assert_eq!(top.len(), 5, "multi-bucket top-k row count: {top:?}");
    assert!(
        top.iter().all(|id| live_ids.contains(id)),
        "stale base rows occupied the multi-bucket top-k: {top:?}"
    );
    let all = query_ids(&ctx, &ordered("shared", 50)).await;
    assert_eq!(
        all, live_ids,
        "ordered multi-bucket query must return every live row once"
    );
    for term in ["shared", "current", "fresh"] {
        assert_eq!(
            query_id_bodies(&ctx, &wide(term)).await,
            query_id_bodies(&ctx, &exact_wide(term)).await,
            "multi-bucket wide rows differ from exact for '{term}'"
        );
    }
    let shared_bodies = query_id_bodies(&ctx, &wide("shared")).await;
    assert_eq!(shared_bodies.len(), live_ids.len());
    for (id, body) in &shared_bodies {
        let expected = if *id <= 16 {
            format!("shared current live{id}")
        } else {
            format!("shared fresh new{id}")
        };
        assert_eq!(
            body, &expected,
            "multi-bucket wide query returned a stale body for id {id}"
        );
    }
    assert!(
        query_ids_in_order(&ctx, &ordered("legacy", 10))
            .await
            .is_empty(),
        "stale-only term must not surface in any bucket"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// A mutation-backed CDC commit scores ordered queries with live corpus
/// statistics.  The long base documents that the delta hides would otherwise
/// inflate `avgdl` and rank the long two-hit row above the short one-hit row;
/// excluding them makes the index order equal the exact live BM25 fallback.
/// End-to-end S3 text search: schema, data files, text index shards, mutation
/// sidecars, and queries all live in the object store.  Needs the CI RustFS
/// service (`LAKESOUL_TEST_S3_ENDPOINT/BUCKET/ACCESS_KEY/SECRET_KEY`); without
/// it the test is skipped so the local-file suite remains the default.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_cdc_incremental_text_search_matches_exact() {
    use futures::TryStreamExt;
    use lakesoul_common::misc::SecretMap;
    use object_store::{ObjectStore as _, ObjectStoreExt as _};

    let (Ok(endpoint), Ok(bucket), Ok(access_key), Ok(secret_key)) = (
        std::env::var("LAKESOUL_TEST_S3_ENDPOINT"),
        std::env::var("LAKESOUL_TEST_S3_BUCKET"),
        std::env::var("LAKESOUL_TEST_S3_ACCESS_KEY"),
        std::env::var("LAKESOUL_TEST_S3_SECRET_KEY"),
    ) else {
        eprintln!("skipping S3 text e2e: LAKESOUL_TEST_S3_* is not set");
        return;
    };
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let table_name = format!("text_search_s3_{suffix}");
    let _ = client.drop_table(&table_name, "default").await;
    let root = format!("text-search-e2e-{suffix}");
    // `LakeSoulTable::execute_upsert` builds its own session without the CLI
    // object-store options, so publish the same RustFS credentials through
    // the environment for the duration of this test and restore them after.
    let env_keys = [
        "AWS_ENDPOINT",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_REGION",
    ];
    let saved_env: Vec<Option<String>> =
        env_keys.iter().map(|key| std::env::var(key).ok()).collect();
    unsafe {
        std::env::set_var("AWS_ENDPOINT", &endpoint);
        std::env::set_var("AWS_ACCESS_KEY_ID", &access_key);
        std::env::set_var("AWS_SECRET_ACCESS_KEY", &secret_key);
        std::env::set_var("AWS_REGION", "us-east-1");
    }
    let core_args = CoreArgs {
        warehouse_prefix: Some(format!("s3://{bucket}/{root}/warehouse")),
        endpoint: Some(endpoint.clone()),
        s3_bucket: Some(bucket.clone()),
        s3_access_key: Some(access_key.clone()),
        s3_secret_key: Some(secret_key.clone()),
        s3_virtual_host_style: false,
        worker_threads: 2,
    };
    let ctx = crate::create_lakesoul_session_ctx(client.clone(), &core_args).unwrap();

    let text_option = serde_json::json!([{
        "column": "body",
        "tokenizer": "jieba",
        "with_positions": true,
        "stored": false,
        "rebuild_mode": "none"
    }])
    .to_string()
    .replace('\'', "''");
    let location = format!("s3://{bucket}/{root}/{table_name}");
    let create_sql = format!(
        "CREATE EXTERNAL TABLE \"lakesoul\".default.{table_name} (
            id BIGINT NOT NULL PRIMARY KEY,
            body STRING,
            op STRING
         ) STORED AS LAKESOUL \
         LOCATION '{location}' \
         OPTIONS ('text_index_columns' '{text_option}', 'hashBucketNum' '1', \
                  'format.use_cdc' 'true', 'format.cdc_column' 'op', \
                  'index_maintenance' 'deferred')"
    );
    ctx.sql(&create_sql).await.unwrap().collect().await.unwrap();

    let table = LakeSoulTable::for_name(&table_name).await.unwrap();
    let base_bodies: Vec<String> =
        (1i64..=8).map(|id| format!("apple pie {id}")).collect();
    let base_rows: Vec<(i64, &str, &str)> = base_bodies
        .iter()
        .enumerate()
        .map(|(index, body)| (index as i64 + 1, body.as_str(), "insert"))
        .collect();
    table
        .execute_upsert(cdc_int64_batch(&base_rows))
        .await
        .unwrap();

    let table_info = client
        .get_table_info_by_table_name(&table_name, "default")
        .await
        .unwrap()
        .unwrap();
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let options = SecretMap::from_map(core_args.s3_options());
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            options.clone(),
            "body".to_string(),
            partition_desc.clone(),
        )
        .await
        .unwrap()
            > 0
    );

    // Update two rows, tombstone one, and insert a new match.  The base rows
    // stay in the physical index as stale documents under the mutation chain.
    table
        .execute_upsert(cdc_int64_batch(&[
            (3, "zeta", "update"),
            (4, "zeta", "update"),
            (5, "apple pie 5", "delete"),
            (9, "apple tart", "insert"),
        ]))
        .await
        .unwrap();

    let table_info = client
        .get_table_info_by_table_name(&table_name, "default")
        .await
        .unwrap()
        .unwrap();
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            options,
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap()
            > 0
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ordered = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 20"
    );
    let exact_ordered = format!(
        "select id from {base} where text_match(body, 'apple') and id >= 1 \
         order by text_score(body, 'apple') desc limit 20"
    );
    let ids = query_ids_i64_in_order(&ctx, &ordered).await;
    assert_eq!(
        ids,
        query_ids_i64_in_order(&ctx, &exact_ordered).await,
        "S3 incremental text ranking must match the exact live fallback"
    );
    assert_eq!(ids, vec![9, 1, 2, 6, 7, 8], "S3 live rows after CDC");
    let wide = format!(
        "select id, body from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 20"
    );
    let exact_wide = format!(
        "select id, body from {base} where text_match(body, 'apple') and id >= 1 \
         order by text_score(body, 'apple') desc limit 20"
    );
    assert_eq!(
        query_rows_as_strings(&ctx, &wide).await,
        query_rows_as_strings(&ctx, &exact_wide).await,
        "S3 wide incremental text rows must match the exact live fallback"
    );

    let _ = client.drop_table(&table_name, "default").await;
    // Best-effort cleanup of this test's unique S3 prefix.
    if let Ok(store) = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name(&bucket)
        .with_endpoint(&endpoint)
        .with_region("us-east-1")
        .with_access_key_id(&access_key)
        .with_secret_access_key(&secret_key)
        .with_virtual_hosted_style_request(false)
        .with_allow_http(true)
        .build()
    {
        let prefix = object_store::path::Path::from(root.as_str());
        if let Ok(mut stream) = store.list(Some(&prefix)).try_collect::<Vec<_>>().await {
            for meta in stream.drain(..) {
                let _ = store.delete(&meta.location).await;
            }
        }
    }
    for (key, value) in env_keys.iter().zip(saved_env) {
        match value {
            Some(value) => unsafe { std::env::set_var(key, value) },
            None => unsafe { std::env::remove_var(key) },
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_live_stats_match_exact_ranking() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_live_ranking";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    // Keep the shard incremental so the live-statistics path (rather than a
    // full rebuild) is what answers the query.
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("none", 1.0),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();

    let long_live = "apple apple ".to_string() + &"filler ".repeat(18);
    let long_stale = "apple ".repeat(100) + &"filler ".repeat(100);
    let mut base_rows: Vec<(u64, String, &str)> = Vec::new();
    base_rows.push((1, long_live.clone(), "insert"));
    base_rows.push((2, "apple".to_string(), "insert"));
    for id in 3u64..=12 {
        base_rows.push((id, long_stale.clone(), "insert"));
    }
    let base_batch = cdc_batch(
        &base_rows
            .iter()
            .map(|(id, body, op)| (*id, body.as_str(), *op))
            .collect::<Vec<_>>(),
    );
    table.execute_upsert(base_batch).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let ordered = |k: usize| {
        format!(
            "select id from {base} where text_match(body, 'apple') \
             order by text_score(body, 'apple') desc limit {k}"
        )
    };
    let exact_ordered = |k: usize| {
        format!(
            "select id from {base} where text_match(body, 'apple') and id >= 1 \
             order by text_score(body, 'apple') desc limit {k}"
        )
    };
    let wide_ordered = |k: usize| {
        format!(
            "select id, body from {base} where text_match(body, 'apple') \
             order by text_score(body, 'apple') desc limit {k}"
        )
    };
    let wide_exact = |k: usize| {
        format!(
            "select id, body from {base} where text_match(body, 'apple') and id >= 1 \
             order by text_score(body, 'apple') desc limit {k}"
        )
    };

    // Before the update the whole base corpus is live; the long rows carry
    // a hundred hits each and lead the ranking.
    assert_eq!(
        query_ids_in_order(&ctx, &ordered(2)).await,
        vec![3, 4],
        "the base corpus's long twenty-hit rows should lead"
    );

    // Update the long rows to a non-matching body.  They stay in the physical
    // index as stale documents but are hidden by the mutation chain.
    let mut update_rows: Vec<(u64, String, &str)> = Vec::new();
    for id in 3u64..=12 {
        update_rows.push((id, "zeta".to_string(), "update"));
    }
    let update_batch = cdc_batch(
        &update_rows
            .iter()
            .map(|(id, body, op)| (*id, body.as_str(), *op))
            .collect::<Vec<_>>(),
    );
    table.execute_upsert(update_batch).await.unwrap();
    // While the update is pending, the prefix statistics exclude the keys
    // touched by the tail, so the superseded long rows no longer inflate the
    // average length and the live rows rank exactly as the exact fallback.
    assert_eq!(
        query_ids_in_order(&ctx, &ordered(2)).await,
        vec![2, 1],
        "pending base-prefix scoring uses live, tail-excluded statistics"
    );
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 2);
    assert_eq!(mutation_sidecar_count(table_name), 1);

    let catalog = client
        .index_catalog::<lakesoul_text::TextSplitEntry>(lakesoul_common::IndexKind::Text);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = lakesoul_io::index::prefix::shard_index_prefix(
        &files,
        lakesoul_common::IndexKind::Text,
        "body",
    );
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 2);
    assert!(view.mutation_head.is_some());

    // The stale rows are long enough (200 tokens each) that including them,
    // together with the tail rows, inflates avgdl past the point where the
    // two-hit row overtakes the short row.  Live statistics exclude them, so
    // the short one-hit row must now rank first, exactly matching the live
    // exact fallback.
    assert_eq!(
        query_ids_in_order(&ctx, &ordered(2)).await,
        vec![2, 1],
        "incremental index ranking must use live, not inclusive, statistics"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered(2)).await,
        query_ids_in_order(&ctx, &exact_ordered(2)).await,
        "indexed live BM25 order must equal the exact fallback"
    );
    assert_eq!(query_ids_in_order(&ctx, &ordered(1)).await, vec![2]);
    let wide_indexed = query_rows_as_strings(&ctx, &wide_ordered(2)).await;
    assert_eq!(
        wide_indexed,
        query_rows_as_strings(&ctx, &wide_exact(2)).await,
        "wide ordered index rows must match the exact live fallback"
    );
    assert_eq!(
        wide_indexed[0][0], "2",
        "wide ordered ranking must prefer the short live row"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_delete_and_reinsert_of_delta_born_key() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_delta_born_key";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "legacy apple", "insert"),
            (2, "legacy banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let mut files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let search = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_search = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };

    // Round 1: key 5 is born in a delta split (not present in the base).
    table
        .execute_upsert(cdc_batch(&[(5, "delta apple", "insert")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 2);
    assert_eq!(view.segments[1].birth_version, view.version);
    assert_eq!(
        query_ids(&ctx, &search("delta", 10)).await,
        vec![5],
        "delta-born key must be visible"
    );

    // Round 2: delete the delta-born key.  Its only physical document lives
    // in the earlier delta, so the new mutation revision must hide a delta
    // document, not just a base document.
    table
        .execute_upsert(cdc_batch(&[(5, "delta apple", "delete")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(
        view.segments.len(),
        3,
        "deleting a delta-born key appends an empty delta"
    );
    assert_eq!(view.segments[2].num_docs, 0);
    assert_eq!(view.segments[2].birth_version, view.version);
    assert_eq!(view.mutation_records, 2);
    assert!(
        lakesoul_text::text_cdc_incremental_ready(
            &view.segments,
            &files,
            Some("op"),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "delta-born deletion must still prove full coverage"
    );
    for term in ["delta", "apple", "legacy", "banana"] {
        assert_eq!(
            query_ids(&ctx, &search(term, 10)).await,
            query_ids(&ctx, &exact_search(term, 10)).await,
            "match set differs from exact for '{term}' after delta-born delete"
        );
    }
    assert!(
        query_ids(&ctx, &search("delta", 10)).await.is_empty(),
        "deleted delta-born key must not surface from its old delta split"
    );
    assert_eq!(query_ids(&ctx, &search("apple", 10)).await, vec![1]);

    // Round 3: reinsert the same key.  The current document must appear once,
    // and the old delta and base copies must stay hidden.
    table
        .execute_upsert(cdc_batch(&[(5, "delta apple reinserted", "insert")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 4);
    assert_eq!(
        view.segments
            .iter()
            .map(|split| split.birth_version)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(view.mutation_records, 3);
    assert!(lakesoul_text::text_cdc_incremental_ready(
        &view.segments,
        &files,
        Some("op"),
        view.mutation_head.as_deref(),
        view.mutation_records,
        view.version,
    ));
    let mut reinserted = query_ids_in_order(&ctx, &search("delta", 10)).await;
    reinserted.sort_unstable();
    assert_eq!(
        reinserted,
        vec![5],
        "reinserted key must appear exactly once"
    );
    assert_eq!(
        query_id_bodies(
            &ctx,
            &format!(
                "select id, body from {base} where text_match(body, 'delta') \
                 order by id limit 10"
            )
        )
        .await,
        vec![(5, "delta apple reinserted".to_string())]
    );
    assert_eq!(query_ids(&ctx, &search("reinserted", 10)).await, vec![5]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_mixed_healthy_and_pending_buckets_queries_match_exact() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_inc_mixed";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, String, &str)> = (1u64..=60)
        .map(|id| {
            let body = match id % 3 {
                0 => "apple banana",
                1 => "apple bread",
                _ => "apple tart",
            };
            (id, body.to_string(), "insert")
        })
        .collect();
    let base_rows: Vec<(u64, &str, &str)> = base_rows
        .iter()
        .map(|(id, body, op)| (*id, body.as_str(), *op))
        .collect();
    table.execute_upsert(cdc_batch(&base_rows)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 4);

    // Round 1: one incremental CDC delta across the touched buckets.  One
    // bucket receives no new files and keeps its single healthy base split.
    table
        .execute_upsert(cdc_batch(&[
            (1, "cherry tart", "update"),
            (2, "banana bread", "delete"),
            (500, "apple banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let after_round1 = split_count(table_name);
    assert!(
        after_round1 > 4,
        "round 1 must append delta splits to the touched buckets"
    );

    // Round 2 stays pending: its buckets carry a mutation-backed incremental
    // prefix.  The pending-tail hybrid admits that prefix through its mutation
    // chain, so stale prefix documents are filtered before top-k and the raw
    // tail touched set hides superseded keys; untouched incremental buckets
    // keep their index-only paths.
    table
        .execute_upsert(cdc_batch(&[
            (3, "elder flower", "update"),
            (4, "elder flower", "update"),
            (5, "apple tart", "delete"),
            (600, "elder flower", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        after_round1,
        "deferred writes must not add index splits"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by id limit 100"
        )
    };
    let exact_filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 100"
        )
    };
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by id limit 100"
        )
    };
    let exact_wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 100"
        )
    };
    let wide_ordered = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let sorted_body_rows = |mut rows: Vec<(u64, String)>| {
        rows.sort_by_key(|(id, _)| *id);
        rows
    };

    for term in ["apple", "banana", "bread", "tart", "cherry", "elder"] {
        assert_eq!(
            query_ids(&ctx, &filter(term)).await,
            query_ids(&ctx, &exact_filter(term)).await,
            "mixed healthy/pending CDC match set differs from exact for '{term}'"
        );
        assert_eq!(
            query_id_bodies(&ctx, &wide(term)).await,
            query_id_bodies(&ctx, &exact_wide(term)).await,
            "mixed healthy/pending CDC wide rows differ from exact for '{term}'"
        );
    }
    assert_eq!(query_ids(&ctx, &filter("cherry")).await, vec![1]);
    assert_eq!(query_ids(&ctx, &filter("elder")).await, vec![3, 4, 600]);
    assert_eq!(
        query_id_bodies(&ctx, &wide("elder")).await,
        vec![
            (3, "elder flower".to_string()),
            (4, "elder flower".to_string()),
            (600, "elder flower".to_string()),
        ]
    );
    assert!(
        !query_ids(&ctx, &filter("apple")).await.contains(&2),
        "round-1 deleted prefix key must stay hidden"
    );
    assert!(
        !query_ids(&ctx, &filter("apple")).await.contains(&5),
        "pending-deleted key must stay hidden"
    );
    assert!(
        !query_ids(&ctx, &filter("tart")).await.contains(&3),
        "pending update must hide the old tart body of key 3"
    );
    assert!(
        !query_ids(&ctx, &filter("banana")).await.contains(&4),
        "pending update must hide the old banana body of key 4"
    );
    let top = query_ids_in_order(&ctx, &ordered("apple", 5)).await;
    assert_eq!(top.len(), 5, "mixed top-k row count: {top:?}");
    let exact_top = query_ids_in_order(&ctx, &exact_filter("apple")).await;
    assert!(
        top.iter().all(|id| exact_top.contains(id)),
        "stale rows occupied the mixed top-k: {top:?}"
    );
    // Wide ordered queries exercise the materialised hybrid while the mixed
    // buckets carry mutation-backed CDC prefixes.  Every returned row must be
    // a current visible row with its up-to-date body, and small match sets
    // must equal the exact scan.
    for term in ["elder", "cherry", "apple", "banana"] {
        let all_current = query_id_bodies(&ctx, &exact_wide(term)).await;
        let wide_top = query_id_bodies(&ctx, &wide_ordered(term)).await;
        assert!(
            wide_top.iter().all(|row| all_current.contains(row)),
            "wide materialised hybrid returned a stale row for '{term}': {wide_top:?}"
        );
        if all_current.len() <= 10 {
            assert_eq!(
                sorted_body_rows(wide_top),
                sorted_body_rows(all_current),
                "wide materialised hybrid did not return every current row for '{term}'"
            );
        }
    }
    assert_eq!(
        sorted_body_rows(query_id_bodies(&ctx, &wide_ordered("elder")).await),
        vec![
            (3, "elder flower".to_string()),
            (4, "elder flower".to_string()),
            (600, "elder flower".to_string()),
        ]
    );

    // Catch up the pending round; every bucket must now be incremental or a
    // clean base and the queries must stay exact.
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let mut buckets: std::collections::BTreeMap<u32, Vec<String>> =
        std::collections::BTreeMap::new();
    for file in &files {
        let bucket =
            lakesoul_io::helpers::extract_hash_bucket_id(file).expect("bucket id");
        buckets.entry(bucket).or_default().push(file.clone());
    }
    assert_eq!(buckets.len(), 4);
    for (bucket, bucket_files) in &buckets {
        let prefix = shard_index_prefix(bucket_files, IndexKind::Text, "body");
        let view = catalog.resolve(&prefix).await.unwrap().unwrap();
        assert!(
            lakesoul_text::text_cdc_incremental_ready(
                &view.segments,
                bucket_files,
                Some("op"),
                view.mutation_head.as_deref(),
                view.mutation_records,
                view.version,
            ),
            "bucket {bucket} must be query-ready after catch-up"
        );
    }
    for term in ["apple", "banana", "bread", "tart", "cherry", "elder"] {
        assert_eq!(
            query_ids(&ctx, &filter(term)).await,
            query_ids(&ctx, &exact_filter(term)).await,
            "caught-up mixed CDC match set differs from exact for '{term}'"
        );
        assert_eq!(
            query_id_bodies(&ctx, &wide(term)).await,
            query_id_bodies(&ctx, &exact_wide(term)).await,
            "caught-up mixed CDC wide rows differ from exact for '{term}'"
        );
    }
    assert_eq!(query_ids(&ctx, &filter("elder")).await, vec![3, 4, 600]);
    assert_eq!(
        sorted_body_rows(query_id_bodies(&ctx, &wide_ordered("elder")).await),
        vec![
            (3, "elder flower".to_string()),
            (4, "elder flower".to_string()),
            (600, "elder flower".to_string()),
        ],
        "caught-up wide ordered hybrid must keep returning current bodies"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_pending_tail_hybrid_hides_stale_prefix_documents() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_inc_pending_hybrid";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple base one", "insert"),
            (2, "apple base two", "insert"),
            (3, "banana base three", "insert"),
            (4, "cherry base four", "insert"),
            (5, "date base five", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);

    // Round 1 is caught up as a mutation-backed delta: the prefix is now a
    // base snapshot plus a delta split with a live mutation chain.
    table
        .execute_upsert(cdc_batch(&[
            (1, "apricot delta one", "update"),
            (3, "blueberry delta three", "update"),
            (5, "date base five", "delete"),
            (6, "apricot delta six", "insert"),
            (7, "apricot delta seven", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 2);
    assert_eq!(mutation_sidecar_count(table_name), 1);

    // Round 2 stays pending.  The tail updates keys from the base and delta
    // (1, 4, 6), deletes a base-only key (2), empties a delta document (7),
    // and inserts two new keys (8, 15).  All of these are outside the prefix
    // commit; the touched set must hide every stale prefix copy before top-k.
    table
        .execute_upsert(cdc_batch(&[
            (1, "cherry tail one", "update"),
            (2, "apple base two", "delete"),
            (4, "apple tail four", "update"),
            (6, "elder tail six", "update"),
            (7, "", "update"),
            (8, "apple tail eight", "insert"),
            (15, "apricot tail fifteen", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        2,
        "pending tail must not add splits"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let wide_ordered = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let exact_wide = |term: &str| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let sorted_bodies = |mut rows: Vec<(u64, String)>| {
        rows.sort_by_key(|(id, _)| *id);
        rows
    };

    // Current visible rows: 1 cherry, 3 blueberry delta, 4 apple, 6 elder,
    // 8 apple, 15 apricot; 2 and 5 are deleted and 7 has empty text.
    for term in [
        "apple",
        "apricot",
        "cherry",
        "elder",
        "blueberry",
        "delta",
        "base",
        "date",
        "banana",
    ] {
        assert_eq!(
            query_ids(&ctx, &ordered(term, 10)).await,
            query_ids(&ctx, &exact_ordered(term, 10)).await,
            "mutation-backed pending hybrid match set differs from exact for '{term}'"
        );
        assert_eq!(
            sorted_bodies(query_id_bodies(&ctx, &wide_ordered(term)).await),
            sorted_bodies(query_id_bodies(&ctx, &exact_wide(term)).await),
            "mutation-backed pending hybrid wide rows differ from exact for '{term}'"
        );
    }
    assert_eq!(query_ids(&ctx, &ordered("apple", 10)).await, vec![4, 8]);
    assert_eq!(
        query_ids(&ctx, &ordered("apricot", 10)).await,
        vec![15],
        "stale base and delta apricot documents must be hidden"
    );
    assert_eq!(
        query_ids(&ctx, &ordered("cherry", 10)).await,
        vec![1],
        "the tail update of a delta key must return only the current body"
    );
    assert_eq!(
        query_ids(&ctx, &ordered("elder", 10)).await,
        vec![6],
        "the tail update of a delta-born key must hide the old delta document"
    );
    assert_eq!(query_ids(&ctx, &ordered("blueberry", 10)).await, vec![3]);
    assert!(
        query_ids(&ctx, &ordered("base", 10)).await.is_empty(),
        "base-only bodies superseded or deleted in the prefix/tail must stay hidden"
    );
    let top = query_ids_in_order(&ctx, &ordered("apple", 1)).await;
    assert_eq!(top.len(), 1);
    assert!(
        top[0] == 4 || top[0] == 8,
        "a stale apple document won the top-1: {top:?}"
    );
    assert_eq!(
        sorted_bodies(query_id_bodies(&ctx, &wide_ordered("apple")).await),
        vec![
            (4, "apple tail four".to_string()),
            (8, "apple tail eight".to_string()),
        ],
        "wide materialisation must return current bodies for top-k ranks"
    );

    // Catch up the pending tail: the hybrid must stay exact across the
    // transition to a fully covered incremental commit.
    assert!(catch_up_text_index(&client, table_name).await > 0);
    for term in ["apple", "apricot", "cherry", "elder", "blueberry", "delta"] {
        assert_eq!(
            query_ids(&ctx, &ordered(term, 10)).await,
            query_ids(&ctx, &exact_ordered(term, 10)).await,
            "caught-up incremental match set differs from exact for '{term}'"
        );
        assert_eq!(
            sorted_bodies(query_id_bodies(&ctx, &wide_ordered(term)).await),
            sorted_bodies(query_id_bodies(&ctx, &exact_wide(term)).await),
            "caught-up incremental wide rows differ from exact for '{term}'"
        );
    }
    assert!(query_ids(&ctx, &ordered("base", 10)).await.is_empty());
    assert_eq!(query_ids(&ctx, &ordered("apricot", 10)).await, vec![15]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Assert that the indexed result (index/global-stats path) matches the exact
/// live fallback for `term` in strict order, score values and ordered ids.
async fn assert_cdc_hybrid_strict_ranking(
    ctx: &Arc<SessionContext>,
    base: &str,
    term: &str,
) {
    let scored = format!(
        "select id, text_score(body, '{term}') as score from {base} \
         where text_match(body, '{term}') order by score desc limit 10"
    );
    let exact_scored = format!(
        "select id, text_score(body, '{term}') as score from {base} \
         where text_match(body, '{term}') and id >= 1 order by score desc limit 10"
    );
    let indexed = query_id_scores(ctx, &scored).await;
    let exact = query_id_scores(ctx, &exact_scored).await;
    let indexed_ids: Vec<u64> = indexed.iter().map(|(id, _)| *id).collect();
    let exact_ids: Vec<u64> = exact.iter().map(|(id, _)| *id).collect();
    assert_eq!(
        indexed_ids, exact_ids,
        "indexed BM25 order must equal exact live order for '{term}'"
    );
    for ((id, got), (_, want)) in indexed.iter().zip(&exact) {
        assert!(
            (got - want).abs() <= 1e-4,
            "indexed BM25 score for id {id} must equal exact score for '{term}': \
             got {got}, want {want}"
        );
    }
    let ordered = format!(
        "select id from {base} where text_match(body, '{term}') \
         order by text_score(body, '{term}') desc limit 10"
    );
    let exact_ordered = format!(
        "select id from {base} where text_match(body, '{term}') and id >= 1 \
         order by text_score(body, '{term}') desc limit 10"
    );
    assert_eq!(
        query_ids_in_order(ctx, &ordered).await,
        query_ids_in_order(ctx, &exact_ordered).await,
        "ordered ids must equal exact live order for '{term}'"
    );
}

/// Strict BM25 ranking (order *and* scores) for a mutation-backed CDC
/// multi-split prefix plus a pending tail.  The match-set assertions in
/// [`cdc_incremental_pending_tail_hybrid_hides_stale_prefix_documents`] allow
/// tie drift; this test pins the total order and scores:
/// - pure mutation window (caught-up 2-split and 3-split commits): exact
///   equality with the live exact fallback (same order and scores);
/// - pending tail: prefix live statistics exclude the keys touched by the tail,
///   so the pending hybrid has the same live order and scores as the exact
///   fallback, while current bodies and the exact live match set are required.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_pending_tail_hybrid_matches_exact_ranking_and_scores() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_inc_pending_ranking";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("none", 1.0),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple apple apple orchard", "insert"),
            (2, "apple orchard", "insert"),
            (3, "apple apple", "insert"),
            (4, "banana apple", "insert"),
            (5, "cherry", "insert"),
            (6, "apple orchard orchard orchard", "insert"),
            (7, "apple apple apple apple", "insert"),
            (8, "date apple", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);

    // Round 1 is caught up as a mutation-backed CDC delta: the prefix becomes
    // a base snapshot plus a delta split with a live mutation chain.
    table
        .execute_upsert(cdc_batch(&[
            (1, "apricot apple", "update"),
            (2, "apple apple apple apple apple", "update"),
            (8, "date apple", "delete"),
            (9, "apple apple orchard", "insert"),
            (10, "apple", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 2);
    assert_eq!(mutation_sidecar_count(table_name), 1);

    // Pure mutation window (no pending tail): the live-filtered index-only
    // path must produce the exact live total order and scores, because the
    // mutation chain hides every stale physical prefix document from the live
    // statistics used by the exact fallback.
    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_ordered = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let wide_ordered = |term: &str, k: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_wide = |term: &str, k: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let terms = [
        "apple", "orchard", "apricot", "cherry", "banana", "date", "base",
    ];
    for term in terms {
        assert_cdc_hybrid_strict_ranking(&ctx, &base, term).await;
    }
    assert_eq!(
        query_ids_in_order(&ctx, &ordered("apple", 10)).await,
        vec![2, 7, 3, 10, 9, 1, 4, 6],
        "mutation-window live BM25 must rank the current rows strictly"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered("orchard", 10)).await,
        vec![6, 9],
        "mutation-window live BM25 must rank the current orchard rows strictly"
    );

    // Round 2 stays pending.  It updates both a base key (3) and a delta-born
    // key (9), deletes a base-only key (7), suppresses a row to empty text (4),
    // and inserts two new keys (11, 12).  The touched set must hide every stale
    // prefix copy before top-k and the returned rows must be current versions.
    table
        .execute_upsert(cdc_batch(&[
            (3, "apple apple apple apple apple apple", "update"),
            (9, "apple apple apple apple apple apple apple", "update"),
            (7, "apple apple apple apple", "delete"),
            (4, "", "update"),
            (11, "apple apple apple", "insert"),
            (12, "apple orchard apple", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        2,
        "pending tail must not add splits"
    );

    // Pending-tail contract: prefix live statistics exclude every key touched
    // by the pending tail, and the tail contributes its current rows.  Scores
    // and order therefore equal the live exact fallback while the match set and
    // current bodies remain exact.
    for term in terms {
        assert_eq!(
            query_ids(&ctx, &ordered(term, 10)).await,
            query_ids(&ctx, &exact_ordered(term, 10)).await,
            "pending hybrid must return the exact current match set for '{term}'"
        );
        assert_cdc_hybrid_strict_ranking(&ctx, &base, term).await;
    }
    assert!(
        query_ids(&ctx, &ordered("date", 10)).await.is_empty(),
        "deleted base and delta rows must not resurrect for the pending hybrid"
    );
    assert!(
        query_ids(&ctx, &ordered("banana", 10)).await.is_empty(),
        "a base row updated to empty text must be suppressed by the pending hybrid"
    );
    let pending_apple_order: [u64; 8] = [9, 3, 2, 11, 12, 10, 1, 6];
    let indexed_apple = query_id_scores(
        &ctx,
        &format!(
            "select id, text_score(body, 'apple') as score from {base} \
             where text_match(body, 'apple') order by score desc limit 10"
        ),
    )
    .await;
    assert_eq!(
        indexed_apple.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        pending_apple_order,
        "pending hybrid must follow the live BM25 ranking for apple"
    );
    let mut unique_ids: Vec<u64> = indexed_apple.iter().map(|(id, _)| *id).collect();
    unique_ids.sort_unstable();
    unique_ids.dedup();
    assert_eq!(
        unique_ids.len(),
        indexed_apple.len(),
        "a tail-updated key must appear exactly once (current version only)"
    );
    assert!(
        indexed_apple.iter().all(|(id, _)| !matches!(id, 4 | 7 | 8)),
        "pending hybrid must never rank stale/deleted/suppressed keys: {indexed_apple:?}"
    );
    let pending_id9 = indexed_apple.iter().find(|(id, _)| *id == 9).unwrap().1;
    assert!(
        (pending_id9 - 0.2758847).abs() <= 2e-3,
        "pending hybrid live score for id 9 must match the exact fallback: \
         got {pending_id9}"
    );
    // Current tail bodies must surface for every pending return, in the live
    // BM25 order.
    let current_bodies: std::collections::BTreeMap<u64, &str> = [
        (1, "apricot apple"),
        (2, "apple apple apple apple apple"),
        (3, "apple apple apple apple apple apple"),
        (6, "apple orchard orchard orchard"),
        (9, "apple apple apple apple apple apple apple"),
        (10, "apple"),
        (11, "apple apple apple"),
        (12, "apple orchard apple"),
    ]
    .into_iter()
    .collect();
    assert_eq!(
        query_rows_as_strings(&ctx, &wide_ordered("apple", 10)).await,
        pending_apple_order
            .iter()
            .map(|id| vec![id.to_string(), current_bodies[id].to_string()])
            .collect::<Vec<_>>(),
        "pending hybrid must materialise current bodies in live BM25 order"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered("orchard", 10)).await,
        vec![6, 12],
        "pending hybrid must rank the current orchard rows by live BM25"
    );
    for term in ["apple", "orchard", "apricot", "cherry"] {
        assert_eq!(
            query_id_bodies(&ctx, &wide_ordered(term, 10)).await,
            query_id_bodies(&ctx, &exact_wide(term, 10)).await,
            "pending hybrid must return the current (id, body) set for '{term}'"
        );
    }

    // Catch up the pending tail and re-assert strict live rank/score equality
    // on the fully covered mutation-backed 3-split commit.
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(
        split_count(table_name),
        3,
        "caught-up incremental commit must append a third split"
    );
    for term in terms {
        assert_cdc_hybrid_strict_ranking(&ctx, &base, term).await;
    }
    assert_eq!(
        query_ids_in_order(&ctx, &ordered("apple", 10)).await,
        vec![9, 3, 2, 11, 12, 10, 1, 6],
        "caught-up 3-split live BM25 must keep the strict ranking"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Wide projections beyond `id, body` on a CDC mutation-backed multi-split
/// prefix plus a pending tail: extra payload columns, all columns (`*`),
/// body-only and payload-only projections must materialise current rows for
/// the exact top-k order at both one and two buckets.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_pending_tail_wide_projections_match_exact() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_inc_pending_wide";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_tagged_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("2")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("none", 1.0),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base_rows: Vec<(u64, String, String, &str)> = (1u64..=12)
        .map(|id| {
            let body = match id % 3 {
                0 => format!("apple apple cherry doc{id}"),
                1 => format!("apple banana doc{id}"),
                _ => format!("banana doc{id}"),
            };
            (id, body, format!("tag-{id}"), "insert")
        })
        .collect();
    let base_rows: Vec<(u64, &str, &str, &str)> = base_rows
        .iter()
        .map(|(id, body, tag, op)| (*id, body.as_str(), tag.as_str(), *op))
        .collect();
    table
        .execute_upsert(cdc_tagged_batch(&base_rows))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let base_splits = split_count(table_name);
    assert!(
        base_splits >= 2,
        "two hash buckets must build at least two base splits, got {base_splits}"
    );

    // Caught-up CDC delta: update a base key, delete another, insert two new
    // keys.  The prefix becomes a mutation-backed multi-split chain.
    table
        .execute_upsert(cdc_tagged_batch(&[
            (1, "apple apple apple rebalanced", "tag-1-delta", "update"),
            (4, "apple banana", "tag-4", "delete"),
            (13, "apple apple fresh", "tag-13", "insert"),
            (14, "banana banana", "tag-14", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let delta_splits = split_count(table_name);
    assert!(
        delta_splits > base_splits,
        "caught-up CDC delta must append splits ({base_splits} -> {delta_splits})"
    );

    // Pending tail: update a base key, a delta-born key and an original key,
    // delete a base key, suppress a row to empty text, and insert two keys.
    table
        .execute_upsert(cdc_tagged_batch(&[
            (2, "apple apple apple apple", "tag-2-tail", "update"),
            (3, "apple apple cherry apple", "tag-3-tail", "update"),
            (13, "apple apple apple tail", "tag-13-tail", "update"),
            (5, "banana", "tag-5", "delete"),
            (6, "", "tag-6-empty", "update"),
            (15, "apple apple tail", "tag-15", "insert"),
            (16, "banana apple", "tag-16", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        delta_splits,
        "pending tail must not add splits"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let projections = [
        "id, tag",
        "body, tag",
        "id, body, tag",
        "*",
        "tag",
        "body",
        "id, body, tag, op",
    ];
    for term in ["apple", "banana", "cherry"] {
        for projection in projections {
            let hybrid = format!(
                "select {projection} from {base} where text_match(body, '{term}') \
                 order by text_score(body, '{term}') desc limit 10"
            );
            let exact = format!(
                "select {projection} from {base} where text_match(body, '{term}') and id >= 1 \
                 order by text_score(body, '{term}') desc limit 10"
            );
            let hybrid_rows = query_rows_as_strings(&ctx, &hybrid).await;
            let exact_rows = query_rows_as_strings(&ctx, &exact).await;
            assert_eq!(
                hybrid_rows, exact_rows,
                "projection '{projection}' on pending CDC hybrid must match exact \
                 current rows for '{term}'"
            );
        }
    }

    // The updated tail rows must materialise their current body and tag, and
    // the suppressed row must not surface through any projection.
    let current = query_rows_as_strings(
        &ctx,
        &format!(
            "select id, body, tag from {base} where text_match(body, 'apple') \
             order by text_score(body, 'apple') desc limit 10"
        ),
    )
    .await;
    assert!(
        current.iter().any(|row| row
            == &vec![
                "2".to_string(),
                "apple apple apple apple".to_string(),
                "tag-2-tail".to_string(),
            ]),
        "updated base key 2 must expose its tail body and tag: {current:?}"
    );
    assert!(
        current.iter().any(|row| row
            == &vec![
                "13".to_string(),
                "apple apple apple tail".to_string(),
                "tag-13-tail".to_string(),
            ]),
        "updated delta-born key 13 must expose its tail body and tag: {current:?}"
    );
    let suppressed = query_ids(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'empty') \
             order by text_score(body, 'empty') desc limit 10"
        ),
    )
    .await;
    assert!(
        suppressed.is_empty(),
        "suppressed empty-text row must not match: {suppressed:?}"
    );
    let deleted = query_ids(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'doc4') \
             order by text_score(body, 'doc4') desc limit 10"
        ),
    )
    .await;
    assert!(
        deleted.is_empty(),
        "deleted CDC row 4 must stay hidden: {deleted:?}"
    );

    // Catch up and confirm the same wide projections across the caught-up
    // mutation-backed multi-split commit.
    assert!(catch_up_text_index(&client, table_name).await > 0);
    for term in ["apple", "banana"] {
        for projection in projections {
            let hybrid = format!(
                "select {projection} from {base} where text_match(body, '{term}') \
                 order by text_score(body, '{term}') desc limit 10"
            );
            let exact = format!(
                "select {projection} from {base} where text_match(body, '{term}') and id >= 1 \
                 order by text_score(body, '{term}') desc limit 10"
            );
            assert_eq!(
                query_rows_as_strings(&ctx, &hybrid).await,
                query_rows_as_strings(&ctx, &exact).await,
                "caught-up projection '{projection}' must match exact for '{term}'"
            );
        }
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Time travel must never read the latest text index.  A pinned snapshot view
/// has no index pushdown, so historical rows are resolved by merge-on-read
/// even while the latest shard is a mutation-backed incremental prefix with a
/// pending tail.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_time_travel_pinned_snapshots_ignore_latest_incremental_index() {
    use datafusion::catalog::CatalogProvider;
    use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
    use datafusion::datasource::TableProvider;

    use crate::datasource::table_provider::{LakeSoulTableProvider, TableReadSnapshot};

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_time_travel_incremental";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "base apple", "insert"),
            (2, "base banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let base_ts = partitions[0].timestamp;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Round 1: caught up as a mutation-backed delta (base + delta, chain).
    table
        .execute_upsert(cdc_batch(&[
            (1, "delta cherry", "update"),
            (3, "delta apple", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let round1_ts = partitions[0].timestamp;
    assert!(
        round1_ts > base_ts,
        "fixture timestamps must order the base before round 1"
    );
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Round 2 stays pending: the latest shard has a mutation-backed prefix
    // plus an unindexed tail.
    table
        .execute_upsert(cdc_batch(&[
            (1, "tail elder", "update"),
            (2, "base banana", "delete"),
            (4, "tail apple", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(mutation_sidecar_count(table_name), 1);

    let info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("current table info");
    let io = crate::catalog::create_io_config_builder(
        client.clone(),
        Some(table_name),
        false,
        "default",
        Default::default(),
        Default::default(),
    )
    .await
    .unwrap();
    let plain = LakeSoulTableProvider::try_new(
        &crate::create_lakesoul_session_ctx(client.clone(), &default_args())
            .unwrap()
            .state(),
        client.clone(),
        io.clone().build(),
        Arc::new(info),
    )
    .await
    .unwrap();
    assert!(plain.is_pinned_read() == false);
    let snap0 = plain.snapshot_view(TableReadSnapshot::AsOfMs(base_ts));
    let snap1 = plain.snapshot_view(TableReadSnapshot::AsOfMs(round1_ts));
    assert!(snap0.is_pinned_read() && snap1.is_pinned_read());

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let aliases = Arc::new(MemoryCatalogProvider::new());
    aliases
        .register_schema("public", Arc::new(MemorySchemaProvider::new()))
        .unwrap();
    ctx.register_catalog("text_tt", aliases);
    ctx.register_table("text_tt.public.latest_text", Arc::new(plain))
        .unwrap();
    ctx.register_table("text_tt.public.snap0_text", Arc::new(snap0))
        .unwrap();
    ctx.register_table("text_tt.public.snap1_text", Arc::new(snap1))
        .unwrap();

    let search = |view: &str, term: &str| {
        format!(
            "select id from text_tt.public.{view} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let wide_search = |view: &str, term: &str| {
        format!(
            "select id, body from text_tt.public.{view} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    let sorted_bodies = |mut rows: Vec<(u64, String)>| {
        rows.sort_by_key(|(id, _)| *id);
        rows
    };

    // Snapshot 0 sees only the base rows.
    assert_eq!(
        query_ids(&ctx, &search("snap0_text", "apple")).await,
        vec![1]
    );
    assert_eq!(
        query_ids(&ctx, &search("snap0_text", "banana")).await,
        vec![2]
    );
    assert!(
        query_ids(&ctx, &search("snap0_text", "cherry"))
            .await
            .is_empty()
    );
    assert_eq!(
        sorted_bodies(query_id_bodies(&ctx, &wide_search("snap0_text", "apple")).await),
        vec![(1, "base apple".to_string())],
        "snapshot 0 must not read the latest indexed body"
    );

    // Snapshot 1 sees the base plus the caught-up round-1 delta.
    assert_eq!(
        query_ids(&ctx, &search("snap1_text", "apple")).await,
        vec![3]
    );
    assert_eq!(
        query_ids(&ctx, &search("snap1_text", "cherry")).await,
        vec![1]
    );
    assert_eq!(
        query_ids(&ctx, &search("snap1_text", "banana")).await,
        vec![2]
    );
    assert!(
        query_ids(&ctx, &search("snap1_text", "elder"))
            .await
            .is_empty()
    );
    assert_eq!(
        sorted_bodies(query_id_bodies(&ctx, &wide_search("snap1_text", "cherry")).await),
        vec![(1, "delta cherry".to_string())],
        "snapshot 1 must not read rows added by the pending tail"
    );

    // Latest sees the pending tail over the incremental prefix; historical
    // views must stay unchanged after the pending write.
    assert_eq!(
        query_ids(&ctx, &search("latest_text", "apple")).await,
        vec![3, 4]
    );
    assert_eq!(
        query_ids(&ctx, &search("latest_text", "elder")).await,
        vec![1]
    );
    assert!(
        query_ids(&ctx, &search("latest_text", "banana"))
            .await
            .is_empty()
    );
    assert!(
        query_ids(&ctx, &search("latest_text", "cherry"))
            .await
            .is_empty()
    );
    assert_eq!(
        query_ids(&ctx, &search("snap0_text", "apple")).await,
        vec![1]
    );
    assert_eq!(
        query_ids(&ctx, &search("snap1_text", "apple")).await,
        vec![3]
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_index_rebuilds_on_analyzer_change() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_incremental_analyzer";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple pie", "insert"),
            (2, "banana bread", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    table
        .execute_upsert(cdc_batch(&[
            (1, "cherry tart", "update"),
            (2, "banana bread", "delete"),
            (3, "apple scone", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("incremental CDC commit before analyzer change");
    assert_eq!(view.segments.len(), 2);
    assert!(view.mutation_head.is_some());

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let apple = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10"
    );
    assert_eq!(query_ids_in_order(&ctx, &apple).await, vec![3]);

    // Change only the analyzer.  Data files and the CDC identity stay the
    // same; the incremental chain must not be reused under the new analyzer.
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let mut new_configs = text_configs();
    new_configs[0].params.tokenizer = "default".to_string();
    let mut properties: serde_json::Value =
        serde_json::from_str(&table_info.properties).unwrap();
    properties["text_index_columns"] = serde_json::Value::String(
        crate::text_index::text_index_columns_to_json(&new_configs),
    );
    client
        .update_table_properties(&table_info.table_id, &properties.to_string())
        .await
        .unwrap();

    // Before maintenance catches up, the stale header must force the exact
    // path; the query still sees only current rows.
    let ctx_changed =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    assert_eq!(
        query_ids_in_order(&ctx_changed, &apple).await,
        vec![3],
        "stale-analyzer query must fall back to exact visible rows"
    );

    assert!(catch_up_text_index(&client, table_name).await > 0);
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("rebuilt commit after analyzer change");
    let header: lakesoul_text::TextIndexConfig =
        serde_json::from_slice(&view.header).unwrap();
    assert_eq!(header.tokenizer, "default");
    assert_eq!(
        view.segments.len(),
        1,
        "analyzer change must rebuild into one snapshot split"
    );
    assert!(view.segments[0].cdc_visibility_complete);
    assert!(!view.segments[0].cdc_delta);
    assert_eq!(view.segments[0].birth_version, 1);
    assert!(
        view.segments[0].covers_exactly_for(&files, Some("op")),
        "rebuilt snapshot must cover every active file"
    );
    assert_eq!(
        view.mutation_head, None,
        "a full rebuild must clear the mutation chain"
    );
    assert_eq!(view.mutation_records, 0);
    assert_eq!(query_ids_in_order(&ctx_changed, &apple).await, vec![3]);
    let cherry = format!(
        "select id from {base} where text_match(body, 'cherry') \
         order by text_score(body, 'cherry') desc limit 10"
    );
    assert_eq!(query_ids_in_order(&ctx_changed, &cherry).await, vec![1]);
    assert!(
        query_ids_in_order(
            &ctx_changed,
            &format!(
                "select id from {base} where text_match(body, 'banana') \
                 order by text_score(body, 'banana') desc limit 10"
            )
        )
        .await
        .is_empty(),
        "deleted rows must stay hidden after the analyzer rebuild"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Number of mutation checkpoint objects under a table.
fn mutation_checkpoint_count(table_name: &str) -> usize {
    let root = std::env::current_dir()
        .unwrap()
        .join("default")
        .join(table_name)
        .join("_text_index");
    let mut count = 0usize;
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.to_string_lossy().ends_with(".checkpoint") {
                count += 1;
            }
        }
    }
    count
}

/// Number of mutation sidecar objects (deltas and checkpoints) under a table.
fn mutation_sidecar_count(table_name: &str) -> usize {
    // Partitioned tables keep `_text_index` under each partition directory;
    // walk the whole table directory so both layouts are covered.
    let root = std::env::current_dir()
        .unwrap()
        .join("default")
        .join(table_name);
    let mut count = 0usize;
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.to_string_lossy().contains("_mutations")
                && (path.to_string_lossy().ends_with(".delta")
                    || path.to_string_lossy().ends_with(".checkpoint"))
            {
                count += 1;
            }
        }
    }
    count
}

/// Local directories that hold mutation generation objects for a table.
fn mutation_generation_dirs(table_name: &str) -> Vec<std::path::PathBuf> {
    let root = std::env::current_dir()
        .unwrap()
        .join("default")
        .join(table_name);
    let mut dirs = Vec::new();
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if !path.is_dir() {
                continue;
            }
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            if name.starts_with('g')
                && name.len() > 1
                && name[1..].chars().all(|c| c.is_ascii_digit())
                && path
                    .parent()
                    .and_then(|parent| parent.file_name())
                    .is_some_and(|parent| parent == "_mutations")
            {
                dirs.push(path);
            } else {
                stack.push(path);
            }
        }
    }
    dirs.sort();
    dirs
}

/// Remove every mutation sidecar object under a table, simulating a lost or
/// corrupted chain without touching data files or the catalog commit.
fn remove_mutation_sidecars(table_name: &str) -> usize {
    // Partitioned tables keep `_text_index` under each partition directory;
    // walk the whole table directory so both layouts are covered.
    let root = std::env::current_dir()
        .unwrap()
        .join("default")
        .join(table_name);
    let mut removed = 0usize;
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.to_string_lossy().contains("_mutations")
                && (path.to_string_lossy().ends_with(".delta")
                    || path.to_string_lossy().ends_with(".checkpoint"))
            {
                std::fs::remove_file(&path).unwrap();
                removed += 1;
            }
        }
    }
    removed
}

/// Overwrite every mutation sidecar with invalid bytes, simulating a truncated
/// or corrupted chain object without changing catalog commits or data files.
fn corrupt_mutation_sidecars(table_name: &str) -> usize {
    // Partitioned tables keep `_text_index` under each partition directory;
    // walk the whole table directory so both layouts are covered.
    let root = std::env::current_dir()
        .unwrap()
        .join("default")
        .join(table_name);
    let mut count = 0usize;
    let mut stack = vec![root];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.to_string_lossy().contains("_mutations")
                && (path.to_string_lossy().ends_with(".delta")
                    || path.to_string_lossy().ends_with(".checkpoint"))
            {
                std::fs::write(&path, b"corrupt-mutation-sidecar").unwrap();
                count += 1;
            }
        }
    }
    count
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_mutation_chain_checkpoints_across_rounds() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_checkpoint_chain";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // `none` disables drift/stale consolidation so the chain reaches the
    // 32-record checkpoint threshold in one generation.
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("none", 1.0),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "base apple zero", "insert"),
            (2, "base banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let mut files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let search = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_search = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };

    // 32 deltas: revisions 2..=33, records = 32, no checkpoint yet.
    for round in 0..32u64 {
        let body = format!("round{round} apple live");
        table
            .execute_upsert(cdc_batch(&[(1, body.as_str(), "update")]))
            .await
            .unwrap();
        assert!(
            catch_up_text_index(&client, table_name).await > 0,
            "round {round} was not caught up"
        );
    }
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 33);
    assert_eq!(view.mutation_records, 32);
    assert!(view.mutation_head.is_some());
    assert_eq!(mutation_checkpoint_count(table_name), 0);
    assert_eq!(mutation_sidecar_count(table_name), 32);
    assert!(lakesoul_text::text_cdc_incremental_ready(
        &view.segments,
        &files,
        Some("op"),
        view.mutation_head.as_deref(),
        view.mutation_records,
        view.version,
    ));

    // Round 33 hits the 32-record threshold: the builder merges the chain
    // into a single checkpoint (records = 1).
    table
        .execute_upsert(cdc_batch(&[(1, "round32 apple live", "update")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 34);
    assert_eq!(
        view.mutation_records, 1,
        "the 33rd delta must merge the chain into one checkpoint"
    );
    assert!(view.mutation_head.is_some());
    assert_eq!(mutation_checkpoint_count(table_name), 1);

    // Round 34 appends a delta whose parent is the checkpoint (records = 2).
    // Query filtering must still see every earlier mutation across that
    // checkpoint boundary.
    table
        .execute_upsert(cdc_batch(&[(1, "round33 apple live", "update")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 35);
    assert_eq!(view.mutation_records, 2);
    assert!(
        view.mutation_head
            .as_deref()
            .is_some_and(|head| head.ends_with(".delta")),
        "the tail after a checkpoint must be a delta"
    );
    assert!(lakesoul_text::text_cdc_incremental_ready(
        &view.segments,
        &files,
        Some("op"),
        view.mutation_head.as_deref(),
        view.mutation_records,
        view.version,
    ));

    let current = "round33 apple live";
    let body = format!(
        "select id, body from {base} where text_match(body, 'apple') \
         order by id limit 10"
    );
    assert_eq!(
        query_id_bodies(&ctx, &body).await,
        vec![(1, current.to_string())],
        "the active row must resolve across a checkpointed mutation chain"
    );
    for term in ["apple", "banana", "round0", "round31", "round32", "round33"] {
        assert_eq!(
            query_ids(&ctx, &search(term, 10)).await,
            query_ids(&ctx, &exact_search(term, 10)).await,
            "match set differs from exact for '{term}' across checkpoint"
        );
    }
    assert_eq!(query_ids(&ctx, &search("apple", 10)).await, vec![1]);
    assert_eq!(
        query_ids(&ctx, &search("base", 10)).await,
        vec![2],
        "only the untouched base row 2 keeps its base body"
    );
    assert!(
        query_ids(&ctx, &search("zero", 10)).await.is_empty(),
        "the superseded base body of key 1 must be hidden after 34 updates"
    );
    assert!(
        query_ids(&ctx, &search("round31", 10)).await.is_empty(),
        "the superseded delta before the checkpoint must be hidden"
    );
    assert!(
        query_ids(&ctx, &search("round32", 10)).await.is_empty(),
        "the superseded checkpointed document must be hidden"
    );
    assert_eq!(query_ids(&ctx, &search("round33", 10)).await, vec![1]);
    let top = query_ids_in_order(&ctx, &search("apple", 1)).await;
    assert_eq!(top, vec![1], "stale revisions must not win a small top-k");

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_missing_mutation_chain_rebuilds_even_in_none_mode() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_missing_chain";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // `none` disables drift/stale consolidation.  A missing chain must still
    // force a rebuild before any new delta is appended to it.
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("none", 1.0),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "base apple", "insert"),
            (2, "base banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    table
        .execute_upsert(cdc_batch(&[(1, "delta apple", "update")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let mut files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 2);
    assert_eq!(view.mutation_records, 1);
    assert_eq!(mutation_sidecar_count(table_name), 1);

    // Lose the sidecar.  The commit still points at it; a query would fail
    // closed, and the next maintenance pass must not extend the broken chain.
    assert_eq!(remove_mutation_sidecars(table_name), 1);
    assert_eq!(mutation_sidecar_count(table_name), 0);

    table
        .execute_upsert(cdc_batch(&[(2, "delta banana", "update")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(
        view.segments.len(),
        1,
        "a missing chain must be healed by rebuilding a full snapshot"
    );
    assert!(view.segments[0].cdc_visibility_complete);
    assert!(!view.segments[0].cdc_delta);
    assert!(view.segments[0].covers_exactly_for(&files, Some("op")));
    assert!(
        view.mutation_head.is_none() && view.mutation_records == 0,
        "the rebuilt snapshot must not carry the broken mutation chain"
    );
    assert_eq!(mutation_sidecar_count(table_name), 0);
    assert!(lakesoul_text::text_cdc_incremental_ready(
        &view.segments,
        &files,
        Some("op"),
        view.mutation_head.as_deref(),
        view.mutation_records,
        view.version,
    ));

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let search = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let exact_search = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    for term in ["apple", "banana", "base", "delta"] {
        assert_eq!(
            query_ids(&ctx, &search(term, 10)).await,
            query_ids(&ctx, &exact_search(term, 10)).await,
            "match set differs from exact for '{term}' after chain rebuild"
        );
    }
    assert_eq!(
        query_id_bodies(
            &ctx,
            &format!("select id, body from {base} order by id limit 10")
        )
        .await,
        vec![
            (1, "delta apple".to_string()),
            (2, "delta banana".to_string()),
        ]
    );
    assert!(query_ids(&ctx, &search("base", 10)).await.is_empty());

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Health must proactively notice a mutation chain whose sidecars are gone or
/// corrupt even when every active file is already covered and no new write
/// happened.  The same maintenance pass that reports the shard pending must
/// rebuild it into a chain-free snapshot, without waiting for a later write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_broken_mutation_chain_is_detected_and_healed_without_new_writes() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_broken_chain_health";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // `none` disables drift/stale consolidation, so the only reason the shard
    // can be rebuilt here is proactive chain validation.
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    // Zero grace lets the test observe that the old generation's sidecar is
    // reclaimed by the rebuild, instead of lingering until its grace expires.
    let mut configs = text_configs_with_management("none", 1.0);
    configs[0].management.gc_grace_seconds = 0;
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &configs,
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "base apple", "insert"),
            (2, "base banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    table
        .execute_upsert(cdc_batch(&[(1, "delta apple", "update")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 2);
    assert_eq!(view.mutation_records, 1);
    assert_eq!(mutation_sidecar_count(table_name), 1);
    let active_file_count = files.len();

    // Phase 1: lose the sidecar while all active files remain covered.
    assert_eq!(remove_mutation_sidecars(table_name), 1);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        !health.is_caught_up()
            && health.pending_shards == 1
            && health.pending_files == active_file_count,
        "missing mutation chain must make a fully covered shard pending: {health:?}"
    );
    assert!(
        catch_up_text_index(&client, table_name).await > 0,
        "maintenance must rebuild a shard with a missing chain even without new writes"
    );
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(
        view.segments.len(),
        1,
        "the health-triggered rebuild must publish one full snapshot"
    );
    assert!(view.segments[0].cdc_visibility_complete);
    assert!(!view.segments[0].cdc_delta);
    assert!(view.mutation_head.is_none() && view.mutation_records == 0);
    assert!(view.segments[0].covers_exactly_for(&files, Some("op")));
    assert_eq!(mutation_sidecar_count(table_name), 0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.is_caught_up(),
        "the rebuilt snapshot must satisfy the health gate: {health:?}"
    );

    // Phase 2: append a fresh mutation chain, then corrupt its sidecar bytes.
    table
        .execute_upsert(cdc_batch(&[(2, "final banana", "update")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 2);
    assert_eq!(view.mutation_records, 1);
    assert_eq!(mutation_sidecar_count(table_name), 1);
    assert_eq!(corrupt_mutation_sidecars(table_name), 1);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        !health.is_caught_up() && health.pending_shards == 1,
        "corrupt mutation chain must make a fully covered shard pending: {health:?}"
    );
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(
        view.segments.len(),
        1,
        "a corrupt chain must also be healed by a full snapshot"
    );
    assert!(view.mutation_head.is_none() && view.mutation_records == 0);
    assert_eq!(mutation_sidecar_count(table_name), 0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.is_caught_up(),
        "healed target must be caught up: {health:?}"
    );

    // The healed snapshot answers with exactly the current rows and hides the
    // old bodies (both the base and the interrupted delta versions).
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let search = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    assert_eq!(
        query_ids(&ctx, &search("base", 10)).await,
        Vec::<u64>::new()
    );
    assert_eq!(query_ids(&ctx, &search("delta", 10)).await, vec![1]);
    assert_eq!(query_ids(&ctx, &search("final", 10)).await, vec![2]);
    assert_eq!(
        query_id_bodies(
            &ctx,
            &format!("select id, body from {base} order by id limit 10")
        )
        .await,
        vec![
            (1, "delta apple".to_string()),
            (2, "final banana".to_string()),
        ]
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// A CDC delta that loses its publish CAS race must delete the mutation
/// sidecar written for the stale base, leave the old commit queryable, and
/// succeed on retry.  The fault is injected at the commit boundary so the
/// cleanup path runs deterministically rather than by racing two builders.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_delta_cas_conflict_cleans_orphan_mutation_sidecar_and_retries() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_delta_cas_conflict";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("auto", 1.0),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple base", "insert"),
            (2, "banana base", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);
    assert_eq!(mutation_sidecar_count(table_name), 0);

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partition = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap()
        .remove(0);
    let partition_desc = partition.partition_desc.clone();
    let all_files = client
        .get_data_files_of_single_partition(&partition)
        .await
        .unwrap();
    let prefix = shard_index_prefix(&all_files, IndexKind::Text, "body");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);

    // Round 2 is pending: it supersedes key 1 and inserts key 3.  Its loss in
    // the publish race below must not change what queries see.
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple updated", "update"),
            (3, "cherry new", "insert"),
        ]))
        .await
        .unwrap();
    assert_eq!(split_count(table_name), 1);
    assert_eq!(mutation_sidecar_count(table_name), 0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(!health.is_caught_up() && health.pending_shards == 1);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let assert_current = |expected: Vec<(&'static str, Vec<u64>)>| {
        let ctx = Arc::clone(&ctx);
        let base = base.clone();
        async move {
            for (term, ids) in expected {
                let sql = format!(
                    "select id from {base} where text_match(body, '{term}') \
                     order by text_score(body, '{term}') desc limit 10"
                );
                assert_eq!(
                    query_ids(&ctx, &sql).await,
                    ids,
                    "visible rows changed after the CAS failure for '{term}'"
                );
            }
        }
    };
    let current: Vec<(&'static str, Vec<u64>)> = vec![
        ("apple", vec![1]),
        ("banana", vec![2]),
        ("cherry", vec![3]),
        ("base", vec![2]),
    ];
    assert_current(current.clone()).await;

    crate::text_index::test_faults::fail_next_text_delta_commits(table_name, 1);
    let error = crate::index_maintenance::build_pending_indices(
        client.clone(),
        table_name,
        "default",
    )
    .await
    .expect_err("the injected CAS conflict must fail this maintenance round");
    let message = error.to_string();
    assert!(
        message.contains("failed to commit CDC text delta"),
        "unexpected CAS failure message: {message}"
    );

    // The losing sidecar is gone, the base commit is untouched and the shard
    // remains pending for a retry.
    assert_eq!(
        mutation_sidecar_count(table_name),
        0,
        "the unreferenced sidecar written for the stale base must be removed"
    );
    assert_eq!(split_count(table_name), 1);
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.version, 1);
    assert_eq!(view.segments.len(), 1);
    assert!(view.mutation_head.is_none() && view.mutation_records == 0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(!health.is_caught_up() && health.pending_shards == 1);
    assert_current(current.clone()).await;

    // Retrying without the fault publishes the delta and its chain.
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 2);
    assert_eq!(mutation_sidecar_count(table_name), 1);
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.version, 2);
    assert_eq!(view.mutation_records, 1);
    assert_eq!(view.segments.len(), 2);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition_desc,
    )
    .await
    .unwrap();
    assert!(health.is_caught_up());
    assert_current(current.clone()).await;

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// A CDC delta whose publication fence rejects the commit because the text
/// maintenance claim was lost must clean up the split and mutation sidecar
/// written for that attempt.  The old commit stays queryable and the retry
/// publishes normally.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_delta_lost_claim_cleans_orphan_mutation_sidecar_and_retries() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;
    use lakesoul_metadata::text_maintenance::{TEXT_INDEX_EPOCH, TextMaintenanceRequest};
    use std::collections::HashMap;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_delta_lost_claim";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let configs = text_configs_with_management("auto", 1.0);
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &configs,
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple base", "insert"),
            (2, "banana base", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);
    assert_eq!(mutation_sidecar_count(table_name), 0);

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple updated", "update"),
            (3, "cherry new", "insert"),
        ]))
        .await
        .unwrap();
    let partition = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap()
        .remove(0);
    let all_files = client
        .get_data_files_of_single_partition(&partition)
        .await
        .unwrap();
    let prefix = shard_index_prefix(&all_files, IndexKind::Text, "body");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);

    // The maintenance worker's path carries a claim into publication; this is
    // the fence that returns TextMaintenanceClaimLost.
    client
        .ensure_text_maintenance(
            &TextMaintenanceRequest::new(
                &table_info.table_id,
                &partition.partition_desc,
                "body",
                partition.version,
                TEXT_INDEX_EPOCH,
                0,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let claim = client
        .claim_text_maintenance(
            "text-claim-test",
            Some(&table_info.table_id),
            1,
            std::time::Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .expect("queued text target must be claimable");

    let pending: HashMap<_, _> =
        crate::index::build::group_files_by_shard(&all_files, IndexKind::Text, "body")
            .into_iter()
            .map(|(prefix, files)| (prefix, (files, 0)))
            .collect();
    let primary_keys = vec!["id".to_string()];
    let object_store_options = HashMap::new();
    crate::text_index::test_faults::fail_next_text_delta_claims(table_name, 1);
    let error = crate::text_index::auto_build_text_index_claimed(
        &configs,
        &primary_keys,
        &object_store_options,
        &pending,
        Some(&all_files),
        Some("op"),
        &catalog,
        claim.clone(),
        None,
    )
    .await
    .expect_err("the injected claim loss must fail this maintenance round");
    let message = error.to_string();
    assert!(
        message.contains("failed to commit CDC text delta"),
        "unexpected claim-loss message: {message}"
    );
    assert!(
        message.contains("text maintenance publication claim expired or was replaced"),
        "unexpected claim-loss cause: {message}"
    );

    assert_eq!(
        mutation_sidecar_count(table_name),
        0,
        "the sidecar written for the lost claim must be removed"
    );
    assert_eq!(split_count(table_name), 1);
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.version, 1);
    assert_eq!(view.segments.len(), 1);
    assert!(view.mutation_head.is_none() && view.mutation_records == 0);

    let built = crate::text_index::auto_build_text_index_claimed(
        &configs,
        &primary_keys,
        &object_store_options,
        &pending,
        Some(&all_files),
        Some("op"),
        &catalog,
        claim,
        None,
    )
    .await
    .expect("retrying with the live claim must publish");
    assert!(built > 0);
    assert_eq!(split_count(table_name), 2);
    assert_eq!(mutation_sidecar_count(table_name), 1);
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.version, 2);
    assert_eq!(view.mutation_records, 1);
    assert_eq!(view.segments.len(), 2);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// A cleanup delete failure during consolidation must not fail the build or
/// corrupt the new commit.  The GC transaction rolls back, the superseded
/// generation's sidecar stays on disk, and a later GC sweep after the fault is
/// removed reclaims it without touching the live snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_cleanup_failure_is_retried_and_index_stays_exact() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;
    use std::os::unix::fs::PermissionsExt;

    struct RestorePermissions(std::path::PathBuf);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            let _ =
                std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_cleanup_failure";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let mut configs = text_configs_with_management("auto", 1.0);
    configs[0].management.gc_grace_seconds = 0;
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &configs,
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "legacy apple", "insert"),
            (2, "legacy banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);
    assert_eq!(mutation_sidecar_count(table_name), 0);

    table
        .execute_upsert(cdc_batch(&[
            (1, "legacy apple", "delete"),
            (2, "legacy banana", "delete"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(mutation_sidecar_count(table_name), 1);
    let old_generations = mutation_generation_dirs(table_name);
    assert_eq!(
        old_generations.len(),
        1,
        "the delete-only delta must have one live mutation generation"
    );
    let old_generation = old_generations[0].clone();

    // Make the superseded generation directory undeletable.  The next
    // catch-up consolidates into a new generation and its GC sweep fails;
    // the build itself must still succeed.
    std::fs::set_permissions(&old_generation, std::fs::Permissions::from_mode(0o555))
        .unwrap();
    let restore = RestorePermissions(old_generation.clone());
    table
        .execute_upsert(cdc_batch(&[
            (3, "fresh cherry", "insert"),
            (4, "fresh date", "insert"),
        ]))
        .await
        .unwrap();
    assert!(
        catch_up_text_index(&client, table_name).await > 0,
        "a cleanup failure must not fail the publishing build"
    );
    assert_eq!(
        mutation_sidecar_count(table_name),
        1,
        "the undeletable old sidecar must remain until a later GC retry"
    );

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let view = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(view.segments.len(), 1);
    assert_eq!(view.segments[0].num_docs, 2);
    assert!(view.segments[0].covers_exactly_for(&files, Some("op")));
    assert!(view.mutation_head.is_none() && view.mutation_records == 0);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let search = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 10"
        )
    };
    assert!(query_ids(&ctx, &search("legacy")).await.is_empty());
    assert_eq!(query_ids(&ctx, &search("fresh")).await, vec![3, 4]);

    // Remove the fault, retry GC on the same shard, and verify reclamation.
    drop(restore);
    let store = crate::index::store_for_files(&files[0], &Default::default()).unwrap();
    let report = crate::index::gc::gc_shard_now(
        &store,
        &catalog,
        &prefix,
        std::time::Duration::from_secs(0),
        1,
        &|name: &str| name.ends_with(".split"),
    )
    .await
    .expect("GC retry after the cleanup fault must succeed");
    assert!(
        report.objects_deleted > 0,
        "the retry must reclaim the superseded generation's objects: {report:?}"
    );
    assert_eq!(
        mutation_sidecar_count(table_name),
        0,
        "the retry must remove the old mutation sidecar"
    );
    assert!(query_ids(&ctx, &search("legacy")).await.is_empty());
    assert_eq!(query_ids(&ctx, &search("fresh")).await, vec![3, 4]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Concurrent CDC writers plus two maintenance worker threads: workers may
/// race each other (CAS conflict and cleanup), may observe intermediate file
/// sets, and must converge to a healthy index whose query results match the
/// exact visible rows after the writes stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_concurrent_writes_and_workers_converge_to_exact_index() {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_worker_stress";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("auto", 1.0),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();

    let mut expected: BTreeMap<u64, String> = BTreeMap::new();
    let mut base_bodies = Vec::new();
    for id in 1u64..=24 {
        let body = match id % 3 {
            0 => format!("base apple {id}"),
            1 => format!("base banana {id}"),
            _ => format!("base cherry {id}"),
        };
        expected.insert(id, body.clone());
        base_bodies.push(body);
    }
    let base_rows: Vec<(u64, &str, &str)> = base_bodies
        .iter()
        .enumerate()
        .map(|(index, body)| ((index + 1) as u64, body.as_str(), "insert"))
        .collect();
    table.execute_upsert(cdc_batch(&base_rows)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(
        split_count(table_name),
        4,
        "one base split for each of the four buckets"
    );

    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();
    for _ in 0..2 {
        let client = Arc::clone(&client);
        let stop = Arc::clone(&stop);
        let table_name = table_name.to_string();
        workers.push(std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("worker runtime");
            runtime.block_on(async move {
                while !stop.load(Ordering::Relaxed) {
                    // CAS losers are expected under concurrent workers; the
                    // next round retries.  Only a panic would break the test.
                    let _ = crate::index_maintenance::build_pending_indices(
                        Arc::clone(&client),
                        &table_name,
                        "default",
                    )
                    .await;
                    tokio::time::sleep(std::time::Duration::from_millis(8)).await;
                }
            });
        }));
    }

    // Six CDC rounds: update four keys (1..=24), insert one fresh banana key,
    // delete one of the updated keys.  Workers run throughout.
    for round in 0u64..6 {
        let mut rows = Vec::new();
        for offset in 0..4u64 {
            let id = round * 4 + offset + 1;
            let body = format!("round {round} apple {id}");
            expected.insert(id, body.clone());
            rows.push((id, body, "update"));
        }
        let inserted = 100 + round;
        let fresh = format!("fresh banana {inserted}");
        expected.insert(inserted, fresh.clone());
        rows.push((inserted, fresh, "insert"));
        let deleted = round + 1;
        expected.remove(&deleted);
        rows.push((deleted, format!("deleted {deleted}"), "delete"));
        let batch = cdc_batch(
            &rows
                .iter()
                .map(|(id, body, op)| (*id, body.as_str(), *op))
                .collect::<Vec<_>>(),
        );
        table.execute_upsert(batch).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    stop.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.join().expect("maintenance worker thread panicked");
    }

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partition_desc = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap()
        .remove(0)
        .partition_desc;
    let mut last_error = None;
    let mut converged = false;
    for _ in 0..30 {
        match crate::index_maintenance::build_pending_indices(
            client.clone(),
            table_name,
            "default",
        )
        .await
        {
            Ok(_) => {}
            Err(error) => last_error = Some(error.to_string()),
        }
        let health = crate::index_maintenance::text_target_health(
            client.as_ref(),
            &table_info,
            "body",
            &partition_desc,
        )
        .await
        .unwrap();
        if health.is_caught_up() {
            converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(
        converged,
        "concurrent workers did not converge to a healthy index; last error: {last_error:?}"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let query = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 100"
        )
    };
    for term in [
        "apple", "banana", "cherry", "base", "round", "fresh", "deleted",
    ] {
        let mut want: Vec<u64> = expected
            .iter()
            .filter(|(_, body)| body.contains(term))
            .map(|(id, _)| *id)
            .collect();
        want.sort_unstable();
        assert_eq!(
            query_ids(&ctx, &query(term)).await,
            want,
            "post-concurrency match set differs from exact for '{term}'"
        );
    }
    // The visibility of the final top-1 must be a currently visible row.
    let top: Vec<u64> = query_ids_in_order(
        &ctx,
        &format!(
            "select id from {base} where text_match(body, 'apple') \
             order by text_score(body, 'apple') desc limit 1"
        ),
    )
    .await;
    assert_eq!(top.len(), 1);
    assert!(
        expected.contains_key(&top[0]),
        "top-1 returned a deleted or stale row: {top:?}"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_empty_base_rebases_after_reinserts() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_empty_base";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let mut configs = text_configs_with_management("auto", 1.0);
    configs[0].management.gc_grace_seconds = 0;
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &configs,
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "base alpha", "insert"),
            (2, "base beta", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    // Delete every row, then write once more so the next catch-up consolidates
    // the fully mutated base into an empty snapshot (a zero-document base).
    table
        .execute_upsert(cdc_batch(&[
            (1, "base alpha", "delete"),
            (2, "base beta", "delete"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    table
        .execute_upsert(cdc_batch(&[(2, "base beta", "delete")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let prefix = {
        let files = client
            .get_data_files_by_table_name(table_name, "default")
            .await
            .unwrap();
        shard_index_prefix(&files, IndexKind::Text, "body")
    };
    let empty_base = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(
        empty_base.segments.len(),
        1,
        "the empty snapshot must replace the delete history"
    );
    assert_eq!(empty_base.segments[0].num_docs, 0);
    assert!(empty_base.segments[0].cdc_visibility_complete);
    assert!(
        empty_base.mutation_head.is_none(),
        "the empty snapshot must clear the mutation chain"
    );

    // New rows now live only in a delta on top of the empty base.
    table
        .execute_upsert(cdc_batch(&[
            (3, "gamma delta", "insert"),
            (4, "gamma echo", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let two_splits = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(two_splits.segments.len(), 2);
    assert!(two_splits.segments[0].cdc_visibility_complete);
    assert_eq!(two_splits.segments[0].num_docs, 0);
    assert!(two_splits.segments[1].cdc_delta);
    assert_eq!(two_splits.segments[1].num_docs, 2);
    assert!(two_splits.mutation_head.is_some() && two_splits.mutation_records > 0);

    // The next write must re-base this shard: without a base document count
    // the stale ratio still sees every live delta row as mutated, so the
    // empty-base + delta splits collapse into one fresh snapshot.
    table
        .execute_upsert(cdc_batch(&[(3, "gamma changed", "update")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let rebased = catalog.resolve(&prefix).await.unwrap().unwrap();
    assert_eq!(
        rebased.segments.len(),
        1,
        "an empty base must still consolidate once live rows accumulate in deltas"
    );
    assert_eq!(rebased.segments[0].birth_version, 1);
    assert_eq!(rebased.segments[0].num_docs, 2);
    assert!(
        rebased.segments[0].covers_exactly_for(
            &client
                .get_data_files_by_table_name(table_name, "default")
                .await
                .unwrap(),
            Some("op")
        )
    );
    assert!(
        rebased.mutation_head.is_none() && rebased.mutation_records == 0,
        "re-basing must clear the mutation chain"
    );
    assert_eq!(mutation_sidecar_count(table_name), 0);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let search = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    assert_eq!(query_ids(&ctx, &search("gamma", 10)).await, vec![3, 4]);
    assert!(query_ids(&ctx, &search("base", 10)).await.is_empty());

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_rebuild_reclaims_mutation_sidecars() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_cdc_mutation_gc";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // Immediate write-path GC so the test can observe reclamation without
    // waiting for a grace period or an explicit maintenance sweep.
    let mut configs = text_configs_with_management("auto", 1.0);
    configs[0].management.gc_grace_seconds = 0;
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &configs,
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_batch(&[
            (1, "legacy apple", "insert"),
            (2, "legacy banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(mutation_sidecar_count(table_name), 0);

    // Delete every key: the empty CDC delta still carries a mutation chain so
    // the indexed base documents become invisible.  At the default stale
    // ratio the *next* build sees a fully mutated base and consolidates.
    table
        .execute_upsert(cdc_batch(&[
            (1, "legacy apple", "delete"),
            (2, "legacy banana", "delete"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(
        mutation_sidecar_count(table_name),
        1,
        "delete-only delta must publish one mutation sidecar"
    );
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let search = |term: &str, k: usize| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit {k}"
        )
    };
    assert!(
        query_ids(&ctx, &search("legacy", 10)).await.is_empty(),
        "the delete-only incremental delta must hide the whole base"
    );

    // The next write consolidates the fully mutated base into a fresh
    // generation.  GC then reclaims the previous generation's split and
    // mutation sidecar; the new snapshot carries no mutation chain.
    table
        .execute_upsert(cdc_batch(&[
            (3, "fresh cherry", "insert"),
            (4, "fresh date", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("consolidated CDC text commit");
    assert_eq!(
        view.segments.len(),
        1,
        "consolidation must publish one snapshot split"
    );
    assert_eq!(view.segments[0].birth_version, 1);
    assert_eq!(view.segments[0].num_docs, 2);
    assert!(view.segments[0].covers_exactly_for(&files, Some("op")));
    assert_eq!(
        view.mutation_head, None,
        "consolidation must clear the mutation chain"
    );
    assert_eq!(view.mutation_records, 0);
    assert_eq!(
        mutation_sidecar_count(table_name),
        0,
        "GC must reclaim mutation sidecars of the dropped generation"
    );
    assert!(
        query_ids(&ctx, &search("legacy", 10)).await.is_empty(),
        "old generation rows must not surface after consolidation"
    );
    assert_eq!(query_ids(&ctx, &search("fresh", 10)).await, vec![3, 4]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_incremental_text_index_consolidates_drift_and_respects_none_mode() {
    use lakesoul_common::IndexKind;
    use lakesoul_io::index::prefix::shard_index_prefix;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());

    // --- auto mode: accumulated delta documents trigger one full rebuild ---
    let table_name = "text_search_cdc_compact_auto";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("auto", 1.0),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by id limit 50"
        )
    };
    let exact_filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 50"
        )
    };

    table
        .execute_upsert(cdc_batch(&[
            (1, "apple", "insert"),
            (2, "banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let mut files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");

    // Two insert rounds: delta documents equal the base size, which does not
    // yet exceed max_delta_ratio = 1.0, so both rounds stay incremental.
    table
        .execute_upsert(cdc_batch(&[(3, "cherry", "insert"), (4, "date", "insert")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    table
        .execute_upsert(cdc_batch(&[
            (5, "elderberry", "insert"),
            (6, "fig", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("incremental commits before drift");
    assert_eq!(view.segments.len(), 3, "two rounds stay incremental");
    assert_eq!(view.mutation_records, 2);
    assert!(view.mutation_head.is_some());
    assert_eq!(
        view.segments
            .iter()
            .map(|split| split.birth_version)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    // The third round sees 4 delta documents against a 2-document base
    // (ratio 2.0 > 1.0) and consolidates the whole active set into one clean
    // snapshot, clearing the mutation chain.
    table
        .execute_upsert(cdc_batch(&[
            (7, "grape", "insert"),
            (8, "honeydew", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("consolidated CDC commit");
    assert_eq!(
        view.segments.len(),
        1,
        "drift above max_delta_ratio must compact the shard"
    );
    assert_eq!(view.segments[0].num_docs, 8);
    assert!(view.segments[0].cdc_visibility_complete);
    assert!(!view.segments[0].cdc_delta);
    assert_eq!(view.segments[0].birth_version, 1);
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op"));
    assert_eq!(view.mutation_head, None);
    assert_eq!(view.mutation_records, 0);
    assert!(
        view.segments[0].covers_exactly_for(&files, Some("op")),
        "consolidated snapshot must cover every active file"
    );
    for term in [
        "apple",
        "banana",
        "cherry",
        "date",
        "elderberry",
        "fig",
        "grape",
        "honeydew",
    ] {
        assert_eq!(
            query_ids(&ctx, &filter(term)).await,
            query_ids(&ctx, &exact_filter(term)).await,
            "consolidated match set differs from exact for '{term}'"
        );
        assert_eq!(
            query_ids(&ctx, &filter(term)).await,
            vec![term_id(term)],
            "each current row must be visible exactly once for '{term}'"
        );
    }

    // After consolidation the chain restarts: the next round is a delta on
    // top of the clean snapshot, born at the new revision.
    table
        .execute_upsert(cdc_batch(&[(9, "kiwi", "insert"), (10, "lemon", "insert")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("post-consolidation delta");
    assert_eq!(view.segments.len(), 2);
    assert!(view.segments[1].cdc_delta);
    assert_eq!(view.segments[1].birth_version, view.version);
    assert_eq!(view.mutation_records, 1);
    assert_eq!(query_ids(&ctx, &filter("kiwi")).await, vec![9]);
    assert_eq!(query_ids(&ctx, &filter("lemon")).await, vec![10]);
    assert_eq!(query_ids(&ctx, &filter("apple")).await, vec![1]);

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // --- none mode: delete-only histories and drift never auto-compact ---
    let table_name = "text_search_cdc_compact_none";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("none", 1.0),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by id limit 50"
        )
    };
    let exact_filter = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 50"
        )
    };
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple", "insert"),
            (2, "banana", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    table
        .execute_upsert(cdc_batch(&[
            (1, "apple", "delete"),
            (2, "banana", "delete"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    table
        .execute_upsert(cdc_batch(&[
            (3, "cherry", "insert"),
            (4, "date", "insert"),
            (5, "elderberry", "insert"),
            (6, "fig", "insert"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let prefix = shard_index_prefix(&files, IndexKind::Text, "body");
    // Even a later round whose drift and stale ratio reach the auto-rebuild
    // threshold must append a delta: rebuild_mode = none disables automatic
    // consolidation.
    table
        .execute_upsert(cdc_batch(&[(7, "grape", "insert")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("none-mode incremental history");
    assert_eq!(
        view.segments.len(),
        4,
        "none mode must keep appending deltas past the auto-rebuild threshold"
    );
    assert_eq!(
        view.segments
            .iter()
            .map(|split| split.birth_version)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert!(view.mutation_head.is_some());
    assert_eq!(view.mutation_records, 3);
    assert!(
        lakesoul_text::text_cdc_incremental_ready(
            &view.segments,
            &files,
            Some("op"),
            view.mutation_head.as_deref(),
            view.mutation_records,
            view.version,
        ),
        "none-mode history must keep a valid incremental coverage proof"
    );
    for term in [
        "apple",
        "banana",
        "cherry",
        "date",
        "elderberry",
        "fig",
        "grape",
    ] {
        assert_eq!(
            query_ids(&ctx, &filter(term)).await,
            query_ids(&ctx, &exact_filter(term)).await,
            "none-mode match set differs from exact for '{term}'"
        );
    }
    for term in ["apple", "banana"] {
        assert!(
            query_ids(&ctx, &filter(term)).await.is_empty(),
            "delete-only base rows must stay hidden in none mode"
        );
    }
    for (term, id) in [
        ("cherry", 3),
        ("date", 4),
        ("elderberry", 5),
        ("fig", 6),
        ("grape", 7),
    ] {
        assert_eq!(query_ids(&ctx, &filter(term)).await, vec![id]);
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Map a term used by the compaction test to its v1 row id.
fn term_id(term: &str) -> u64 {
    match term {
        "apple" => 1,
        "banana" => 2,
        "cherry" => 3,
        "date" => 4,
        "elderberry" => 5,
        "fig" => 6,
        "grape" => 7,
        "honeydew" => 8,
        _ => panic!("unknown term {term}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_wide_projection_matches_exact_single_split() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_healthy_wide_single";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[
            (1, "apple apple apple"),
            (2, "banana"),
            (3, "apple apple"),
            (4, "cherry apple"),
            (5, "banana apple"),
            (6, "date"),
            (7, "cherry"),
            (8, "apple banana banana"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(
        split_count(table_name),
        1,
        "maintenance build must index the base"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let wide = |term: &str, k: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') \
         order by text_score(body, '{term}') desc limit {k}"
        )
    };
    // `id >= 1` is a residual predicate: it forces the exact whole-query
    // fallback over the same visible rows as the reference.
    let exact = |term: &str, k: usize| {
        format!(
            "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
         order by text_score(body, '{term}') desc limit {k}"
        )
    };
    let wide_scores = |term: &str, k: usize| {
        format!(
            "select id, body, text_score(body, '{term}') as score from {base} \
         where text_match(body, '{term}') \
         order by score desc limit {k}"
        )
    };
    let exact_scores = |term: &str, k: usize| {
        format!(
            "select id, body, text_score(body, '{term}') as score from {base} \
         where text_match(body, '{term}') and id >= 1 \
         order by score desc limit {k}"
        )
    };
    let body_only = |term: &str, k: usize, residual: bool| {
        let residual = if residual { " and id >= 1" } else { "" };
        format!(
            "select body from {base} where text_match(body, '{term}'){residual} \
         order by text_score(body, '{term}') desc limit {k}"
        )
    };
    for (term, k) in [("apple", 5), ("banana", 4), ("cherry", 2)] {
        assert_eq!(
            query_ids_in_order(&ctx, &wide(term, k)).await,
            query_ids_in_order(&ctx, &exact(term, k)).await,
            "healthy single-split wide ranking must match exact for '{term}'"
        );
        assert_eq!(
            query_id_bodies(&ctx, &wide(term, k)).await,
            query_id_bodies(&ctx, &exact(term, k)).await,
            "healthy single-split wide bodies must match exact for '{term}'"
        );
        assert_eq!(
            query_bodies(&ctx, &body_only(term, k, false)).await,
            query_bodies(&ctx, &body_only(term, k, true)).await,
            "healthy single-split body-only projection must match exact for '{term}'"
        );
        let projected = query_id_body_scores(&ctx, &wide_scores(term, k)).await;
        let reference = query_id_body_scores(&ctx, &exact_scores(term, k)).await;
        assert_eq!(
            projected.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
            reference.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
            "healthy single-split wide score ranking must match exact for '{term}'"
        );
        for ((_, body, score), (_, exact_body, exact_score)) in
            projected.iter().zip(&reference)
        {
            assert_eq!(body, exact_body, "current body for '{term}'");
            assert!(
                (*score - *exact_score).abs() < 1e-6,
                "healthy single-split wide score {score} must match exact {exact_score} for '{term}'"
            );
        }
    }

    // The worker rebuilds the single split: the updated row's new
    // body and the empty-text row must be visible only through current rows.
    table
        .execute_upsert(batch(&[(1, "cherry"), (2, "")]))
        .await
        .unwrap();
    for (term, expected_ids) in [
        ("apple", vec![3, 4, 5, 8]),
        ("banana", vec![5, 8]),
        ("cherry", vec![1, 4, 7]),
        ("date", vec![6]),
    ] {
        assert_eq!(
            query_ids(&ctx, &wide(term, 10)).await,
            expected_ids,
            "current match set after update for '{term}'"
        );
        assert_eq!(
            query_id_bodies(&ctx, &wide(term, 10)).await,
            query_id_bodies(&ctx, &exact(term, 10)).await,
            "healthy wide bodies after update for '{term}'"
        );
        assert_eq!(
            query_bodies(&ctx, &body_only(term, 10, false)).await,
            query_bodies(&ctx, &body_only(term, 10, true)).await,
            "healthy body-only projection after update for '{term}'"
        );
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_clean_multi_split_wide_projection_matches_exact_and_overlap_falls_back()
{
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_healthy_wide_multisplit";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[
            (1, "apple banana apple"),
            (2, "apple apple"),
            (3, "banana"),
            (4, "cherry apple"),
            (5, "date banana"),
            (6, "apple"),
            (7, "banana bread"),
            (8, "cherry"),
        ]))
        .await
        .unwrap();
    let build_pending = |table_info: lakesoul_metadata_proto::entity::TableInfo,
                         partition_desc: String| {
        let client = Arc::clone(&client);
        async move {
            crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client,
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap()
        }
    };
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(split_count(table_name), 1);

    // Clean append-only delta: both splits keep the clean-chain proof, so a
    // wide projection can rank index-only and materialise only the top-k.
    table
        .execute_upsert(batch(&[
            (11, "apple banana"),
            (12, "cherry"),
            (13, "banana apple"),
            (14, "apple apple apple"),
        ]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc.clone()).await > 0);
    assert_eq!(split_count(table_name), 2);
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 2);
    assert!(
        view.segments.iter().all(|segment| segment.clean_chain),
        "append-only multi-split base must keep the clean chain"
    );
    let active = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(lakesoul_text::text_index_only_cover(
        &view.segments,
        &active,
        None
    ));

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let assert_wide_matches_exact = |term: &str, k: usize, check_scores: bool| {
        let ctx = Arc::clone(&ctx);
        let base = base.clone();
        let term = term.to_string();
        async move {
            let wide_sql = format!(
                "select id, body from {base} where text_match(body, '{term}') \
                 order by text_score(body, '{term}') desc limit {k}"
            );
            let exact_sql = format!(
                "select id, body from {base} where text_match(body, '{term}') and id >= 1 \
                 order by text_score(body, '{term}') desc limit {k}"
            );
            assert_eq!(
                query_ids_in_order(&ctx, &wide_sql).await,
                query_ids_in_order(&ctx, &exact_sql).await,
                "healthy multi-split wide ranking must match exact for '{term}'"
            );
            assert_eq!(
                query_id_bodies(&ctx, &wide_sql).await,
                query_id_bodies(&ctx, &exact_sql).await,
                "healthy multi-split wide bodies must match exact for '{term}'"
            );
            let body_wide = format!(
                "select body from {base} where text_match(body, '{term}') \
                 order by text_score(body, '{term}') desc limit {k}"
            );
            let body_exact = format!(
                "select body from {base} where text_match(body, '{term}') and id >= 1 \
                 order by text_score(body, '{term}') desc limit {k}"
            );
            assert_eq!(
                query_bodies(&ctx, &body_wide).await,
                query_bodies(&ctx, &body_exact).await,
                "healthy multi-split body-only projection must match exact for '{term}'"
            );
            let wide_scores = format!(
                "select id, body, text_score(body, '{term}') as score from {base} \
                 where text_match(body, '{term}') \
                 order by score desc limit {k}"
            );
            let exact_scores = format!(
                "select id, body, text_score(body, '{term}') as score from {base} \
                 where text_match(body, '{term}') and id >= 1 \
                 order by score desc limit {k}"
            );
            let projected = query_id_body_scores(&ctx, &wide_scores).await;
            let reference = query_id_body_scores(&ctx, &exact_scores).await;
            assert_eq!(
                projected.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
                reference.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
                "healthy multi-split wide score ranking must match exact for '{term}'"
            );
            for ((_, body, score), (_, exact_body, exact_score)) in
                projected.iter().zip(&reference)
            {
                assert_eq!(body, exact_body, "current body for '{term}'");
                if check_scores {
                    assert!(
                        (*score - *exact_score).abs() < 1e-6,
                        "healthy multi-split wide score {score} must match exact {exact_score} for '{term}'"
                    );
                }
            }
        }
    };
    for (term, k) in [("apple", 8), ("banana", 6), ("cherry", 3)] {
        assert_wide_matches_exact(term, k, true).await;
    }

    // An overlapping delta touches base keys: the disjoint multi-split chain
    // still covers every active file, but it is no longer clean.  The wide
    // projection must fall back to full-row verification so stale base rows
    // (for example key 1's old "apple banana apple") never leak.
    table
        .execute_upsert(batch(&[(1, "date"), (2, ""), (15, "apple")]))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    assert!(build_pending(table_info, partition_desc).await > 0);
    assert_eq!(split_count(table_name), 3);
    let view = latest_text_commit(&client, table_name).await;
    assert_eq!(view.segments.len(), 3);
    assert!(
        !view.segments[2].clean_chain,
        "overlapping delta must invalidate the clean chain"
    );
    let active = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert!(!lakesoul_text::text_index_only_cover(
        &view.segments,
        &active,
        None
    ));
    for (term, k) in [("apple", 8), ("banana", 6), ("cherry", 3), ("date", 3)] {
        assert_wide_matches_exact(term, k, false).await;
    }
    assert_eq!(
        query_ids(
            &ctx,
            &format!(
                "select id from {base} where text_match(body, 'apple') order by id limit 20"
            ),
        )
        .await,
        vec![4, 6, 11, 13, 14, 15],
        "stale key 1/2 and old-version rows must be hidden from the wide fallback"
    );
    assert_eq!(
        query_id_bodies(
            &ctx,
            &format!(
                "select id, body from {base} where text_match(body, 'date') \
             order by id limit 10"
            ),
        )
        .await,
        vec![(1, "date".to_string()), (5, "date banana".to_string())]
    );
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clean_wide_projection_materializes_only_requested_extra_columns() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_wide_extra_columns";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(tagged_text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    let rows: Vec<(u64, String, String)> = (1u64..=60)
        .map(|id| {
            let body = if id % 5 == 0 {
                "apple apple cherry".to_string()
            } else if id % 2 == 0 {
                "apple banana".to_string()
            } else {
                "banana apple".to_string()
            };
            (id, body, format!("tag-{id}"))
        })
        .collect();
    let batch_rows: Vec<(u64, &str, &str)> = rows
        .iter()
        .map(|(id, body, tag)| (*id, body.as_str(), tag.as_str()))
        .collect();
    table
        .execute_upsert(tagged_batch(&batch_rows))
        .await
        .unwrap();
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition_desc = partitions[0].partition_desc.clone();
    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info,
            Default::default(),
            "body".to_string(),
            partition_desc,
        )
        .await
        .unwrap();
    assert!(built > 0);
    assert_eq!(
        split_count(table_name),
        4,
        "base build covers all four buckets with one clean split each"
    );

    let base = format!("\"lakesoul\".default.{table_name}");
    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    // The table has an extra `tag` payload column.  Only the requested columns
    // may be read during top-k current-row materialisation; every projection
    // must match the exact fallback's ordering and current values.
    for projection in ["id, tag", "body, tag", "id, body, tag", "*"] {
        let hybrid = format!(
            "select {projection} from {base} where text_match(body, 'apple') \
             order by text_score(body, 'apple') desc limit 10"
        );
        let exact = format!(
            "select {projection} from {base} where text_match(body, 'apple') and id >= 1 \
             order by text_score(body, 'apple') desc limit 10"
        );
        let hybrid_rows = query_rows_as_strings(&ctx, &hybrid).await;
        let exact_rows = query_rows_as_strings(&ctx, &exact).await;
        assert_eq!(hybrid_rows.len(), 10, "projection '{projection}' row count");
        assert_eq!(
            hybrid_rows, exact_rows,
            "projection '{projection}' must materialise the current rows and columns exactly"
        );
    }

    // A deferred update leaves the base shard clean and creates a pending
    // tail.  Materialisation must fetch the updated body and extra tag for the
    // touched key rather than the superseded prefix version.
    table
        .execute_upsert(tagged_batch(&[(
            7,
            "apple apple apple apple",
            "tag-updated-7",
        )]))
        .await
        .unwrap();
    assert_eq!(
        split_count(table_name),
        4,
        "deferred update must keep the base shards and leave a pending tail"
    );
    let hybrid = format!(
        "select id, body, tag from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 5"
    );
    let exact = format!(
        "select id, body, tag from {base} where text_match(body, 'apple') and id >= 1 \
         order by text_score(body, 'apple') desc limit 5"
    );
    let hybrid_rows = query_rows_as_strings(&ctx, &hybrid).await;
    let exact_rows = query_rows_as_strings(&ctx, &exact).await;
    assert_eq!(
        hybrid_rows, exact_rows,
        "pending-tail materialisation must fetch the updated body and extra column"
    );
    assert_eq!(
        hybrid_rows.first().map(Vec::as_slice),
        Some(
            [
                "7".to_string(),
                "apple apple apple apple".to_string(),
                "tag-updated-7".to_string(),
            ]
            .as_slice()
        ),
        "the updated tail row must rank first with its current extra column"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_score_order_filter_query_returns_earliest_ids_not_candidate_top_k() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_filter_order_id";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();

    // More matching rows than the candidate budget (LIMIT 100 -> 1000
    // candidates).  Rows 1..=100 have the lowest BM25 scores, while rows
    // 101..=1100 are short and highly relevant.  `ORDER BY id` must still
    // return ids 1..=100; a score-ordered candidate top-k would drop them.
    let long_filler = "filler ".repeat(50);
    let mut rows: Vec<(u64, String)> = Vec::with_capacity(1100);
    for id in 1..=100u64 {
        rows.push((id, format!("apple {long_filler}")));
    }
    for id in 101..=1100u64 {
        rows.push((id, "apple apple apple".to_string()));
    }
    let owned: Vec<(u64, &str)> =
        rows.iter().map(|(id, body)| (*id, body.as_str())).collect();
    table.execute_upsert(batch(&owned)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert!(
        split_count(table_name) >= 1,
        "the catch-up build must publish at least one split"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let ordered = format!(
        "select id from {base} where text_match(body, 'apple') order by id limit 100"
    );
    let exact = format!(
        "select id from {base} where text_match(body, 'apple') and id >= 1 \
         order by id limit 100"
    );
    let ordered_ids = query_ids_in_order(&ctx, &ordered).await;
    assert_eq!(
        ordered_ids,
        (1..=100u64).collect::<Vec<_>>(),
        "ORDER BY id must return the earliest matching ids even when they have low BM25 scores"
    );
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {ordered}")).await;
    assert!(
        !explain.contains("LakeSoulTextSearchExec"),
        "ORDER BY a non-score column must not use the score-ordered candidate top-k:\n{explain}"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &exact).await,
        (1..=100u64).collect::<Vec<_>>(),
        "exact fallback must return the earliest matching ids"
    );

    // OFFSET on a non-score order must also see every match before skipping.
    let ordered_offset = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by id limit 10 offset 5"
    );
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {ordered_offset}")).await;
    assert!(
        !explain.contains("LakeSoulTextSearchExec"),
        "ORDER BY id with OFFSET must use the exact path:\n{explain}"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &ordered_offset).await,
        (6..=15u64).collect::<Vec<_>>(),
        "ORDER BY id with OFFSET must skip over the earliest matches, not the top scores"
    );

    // An unordered LIMIT/OFFSET query may still use the candidate path: any
    // `OFFSET + LIMIT` matching rows satisfy the SQL contract.
    let unordered_offset = format!(
        "select id from {base} where text_match(body, 'apple') limit 10 offset 5"
    );
    let explain =
        explain_plan(&ctx, &format!("EXPLAIN VERBOSE {unordered_offset}")).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec"),
        "unordered LIMIT/OFFSET may use the index candidate path:\n{explain}"
    );
    let unordered = query_ids_in_order(&ctx, &unordered_offset).await;
    assert_eq!(unordered.len(), 10, "unordered OFFSET must return ten rows");
    assert!(
        unordered.iter().all(|id| (1..=1100).contains(id)),
        "unordered OFFSET returned out-of-range ids: {unordered:?}"
    );

    // An ascending sort over a projected alias and a descending sort must
    // take the same exact path; neither may be truncated by the score-ordered
    // candidate budget.
    for (sql, expected, label) in [
        (
            format!(
                "select id as key from {base} where text_match(body, 'apple') \
                 order by key limit 100"
            ),
            (1..=100u64).collect::<Vec<_>>(),
            "ascending alias order",
        ),
        (
            format!(
                "select id from {base} where text_match(body, 'apple') \
                 order by id desc limit 100"
            ),
            (1001..=1100u64).rev().collect::<Vec<_>>(),
            "descending primary key order",
        ),
    ] {
        let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {sql}")).await;
        assert!(
            !explain.contains("LakeSoulTextSearchExec"),
            "{label} must not use the candidate top-k:\n{explain}"
        );
        assert_eq!(
            query_ids_in_order(&ctx, &sql).await,
            expected,
            "{label} must respect the requested order over every match"
        );
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn score_order_with_offset_returns_the_requested_window() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_score_offset";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();

    // Distinct term frequencies: id=1 is the most relevant, id=20 the least.
    let bodies: Vec<String> = (1..=20u64)
        .map(|id| {
            (1..=(21 - id))
                .map(|_| "apple")
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    let rows: Vec<(u64, &str)> =
        (1..=20u64).zip(bodies.iter().map(String::as_str)).collect();
    table.execute_upsert(batch(&rows)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(split_count(table_name), 1);

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let window = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10 offset 5"
    );
    let exact = format!(
        "select id from {base} where text_match(body, 'apple') and id >= 1 \
         order by text_score(body, 'apple') desc limit 10 offset 5"
    );
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {window}")).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec(column=body, query=\"apple\", top_k=15, order_by=true, force_exact=false)"),
        "the ordered scan must request OFFSET + LIMIT candidates:\n{explain}"
    );
    let got = query_ids_in_order(&ctx, &window).await;
    let expected = query_ids_in_order(&ctx, &exact).await;
    assert_eq!(
        expected,
        (6..=15u64).collect::<Vec<_>>(),
        "exact reference window"
    );
    assert_eq!(
        got, expected,
        "score-ordered OFFSET must return the full requested window"
    );

    // Wide projection, projected score/alias, and residual predicates must
    // all return the same OFFSET window.
    let wide = format!(
        "select id, body from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10 offset 5"
    );
    let wide_exact = format!(
        "select id, body from {base} where text_match(body, 'apple') and id >= 1 \
         order by text_score(body, 'apple') desc limit 10 offset 5"
    );
    assert_eq!(
        query_rows_as_strings(&ctx, &wide).await,
        query_rows_as_strings(&ctx, &wide_exact).await,
        "wide projection must return the full OFFSET window"
    );

    let scored = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') \
         order by score desc limit 10 offset 5"
    );
    let scored_exact = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') and id >= 1 \
         order by score desc limit 10 offset 5"
    );
    let scored_rows = query_id_scores(&ctx, &scored).await;
    let scored_expected = query_id_scores(&ctx, &scored_exact).await;
    assert_eq!(
        scored_rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        (6..=15u64).collect::<Vec<_>>(),
        "projected score with OFFSET must return the full window in order"
    );
    assert_eq!(
        scored_rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        scored_expected
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        "projected score rows with OFFSET must match the exact order"
    );
    for ((_, indexed_score), (_, exact_score)) in scored_rows.iter().zip(&scored_expected)
    {
        assert!(
            (indexed_score - exact_score).abs() < 1e-4,
            "projected score {indexed_score} must be within tolerance of exact {exact_score}"
        );
    }

    // Residual predicate: only ids 1..=12 match, so the window is 6..=12.
    let residual = format!(
        "select id from {base} where text_match(body, 'apple') and id <= 12 \
         order by text_score(body, 'apple') desc limit 10 offset 5"
    );
    let residual_exact = format!(
        "select id from {base} where text_match(body, 'apple') and id <= 12 and id >= 1 \
         order by text_score(body, 'apple') desc limit 10 offset 5"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &residual).await,
        (6..=12u64).collect::<Vec<_>>(),
        "residual predicate + OFFSET must not be truncated before the filter"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &residual).await,
        query_ids_in_order(&ctx, &residual_exact).await,
    );

    // An offset inside the match set returns the remaining rows; an offset
    // past the match set returns an empty result instead of failing.
    let tail_window = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10 offset 15"
    );
    assert_eq!(
        query_ids_in_order(&ctx, &tail_window).await,
        (16..=20u64).collect::<Vec<_>>(),
        "offset inside the match set must return the remaining rows"
    );
    let past_end = format!(
        "select id from {base} where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 10 offset 25"
    );
    assert!(
        query_ids_in_order(&ctx, &past_end).await.is_empty(),
        "offset past the match set must return no rows"
    );

    // Deep pagination above the internal candidate budget must keep the
    // marker (so score projections remain evaluable) but force the exact
    // scan; it must not request an unbounded score top-k heap.
    let deep = format!(
        "select id, text_score(body, 'apple') as score from {base} \
         where text_match(body, 'apple') \
         order by text_score(body, 'apple') desc limit 1 offset 10000"
    );
    let explain = explain_plan(&ctx, &format!("EXPLAIN VERBOSE {deep}")).await;
    assert!(
        explain.contains("LakeSoulTextSearchExec(column=body, query=\"apple\", top_k=10000, order_by=true, force_exact=true)"),
        "deep pagination must clamp the marker top_k and force exact scoring:\n{explain}"
    );
    assert!(
        query_id_scores(&ctx, &deep).await.is_empty(),
        "deep OFFSET with a projected score must return an empty result, not an error"
    );
    let deep_filter = format!(
        "select id from {base} where text_match(body, 'apple') limit 10 offset 10000"
    );
    assert!(
        query_ids_in_order(&ctx, &deep_filter).await.is_empty(),
        "deep unordered OFFSET must return an empty result"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Data compaction replaces a shard's active data files.  The text index must
/// not trust its old coverage proof between the data compaction commit and the
/// next text catch-up: queries fall back to exact and still return current
/// rows.  The worker catch-up then rebuilds the shard from the compacted file,
/// restoring the index-only proof without a query-time fallback.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_cdc_data_compaction_keeps_queries_exact_and_reindexes() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_non_cdc_data_compaction";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[
            (1, "apple one"),
            (2, "banana two"),
            (3, "uniqueemerald three"),
            (4, "date four"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    table
        .execute_upsert(batch(&[(1, "apricot alpha"), (2, "blueberry beta")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    table
        .execute_upsert(batch(&[(3, "cranberry gamma"), (4, "date delta")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let partition = partitions.first().expect("partition").clone();
    let infos = client
        .get_data_file_infos_of_single_partition(&partition)
        .await
        .unwrap();
    assert_eq!(infos.len(), 3, "three data files before compaction");
    let root = table_info
        .table_path
        .strip_prefix("file://")
        .unwrap_or(&table_info.table_path)
        .trim_end_matches('/')
        .to_string();
    let bucket =
        lakesoul_metadata::transfusion::DataFileInfo::parse_bucket_id(&infos[0].path)
            .unwrap_or(0);
    let output = format!(
        "{root}/part-compacttest{}_{bucket:04}.parquet",
        std::process::id()
    );
    let paths = infos
        .iter()
        .map(|file| {
            file.path
                .strip_prefix("file://")
                .unwrap_or(&file.path)
                .to_string()
        })
        .collect::<Vec<_>>();
    let options =
        lakesoul_io::compaction::CompactToOneOptions::new(vec!["id".to_string()]);
    let result = lakesoul_io::compaction::compact_to_one_file(&paths, &output, &options)
        .await
        .unwrap();
    assert_eq!(
        result.output_rows, 4,
        "compaction must keep one row per key"
    );
    let new_file = lakesoul_metadata::transfusion::DataFileInfo {
        partition_desc: partition.partition_desc.clone(),
        path: format!("file://{output}"),
        file_op: "add".to_string(),
        size: result.output_bytes as i64,
        bucket_id: Some(bucket),
        modification_time: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64,
        file_exist_cols: result.file_exist_cols.join(","),
    };
    client
        .commit_compaction(table_name, "default", vec![new_file], vec![partition])
        .await
        .unwrap();

    let active_after = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    assert_eq!(active_after.len(), 1, "one compacted data file");
    let view_before = latest_text_commit(&client, table_name).await;
    assert!(
        !lakesoul_text::text_index_only_cover(&view_before.segments, &active_after, None),
        "the old text proof must reject the replaced data files"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let match_ids = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') order by id limit 20"
        )
    };
    let exact_match_ids = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 20"
        )
    };
    let score_order = |term: &str| {
        format!(
            "select id from {base} where text_match(body, '{term}') \
             order by text_score(body, '{term}') desc limit 20"
        )
    };
    for term in [
        "apple",
        "banana",
        "apricot",
        "blueberry",
        "uniqueemerald",
        "cranberry",
        "date",
        "four",
        "delta",
    ] {
        assert_eq!(
            query_ids(&ctx, &match_ids(term)).await,
            query_ids(&ctx, &exact_match_ids(term)).await,
            "query after data compaction and before text catch-up must match current rows for '{term}'"
        );
    }

    assert!(
        catch_up_text_index(&client, table_name).await > 0,
        "worker catch-up must repair the text proof after data compaction"
    );
    let view_after = latest_text_commit(&client, table_name).await;
    assert!(
        lakesoul_text::text_index_only_cover(&view_after.segments, &active_after, None),
        "the rebuilt text proof must cover the compacted file"
    );
    let expected_terms: &[(&str, &[u64])] = &[
        ("apple", &[]),
        ("banana", &[]),
        ("apricot", &[1]),
        ("blueberry", &[2]),
        ("uniqueemerald", &[]),
        ("cranberry", &[3]),
        ("date", &[4]),
        ("delta", &[4]),
    ];
    for (term, expected) in expected_terms {
        assert_eq!(
            query_ids(&ctx, &match_ids(term)).await,
            expected.to_vec(),
            "reindexed query must expose current rows for '{term}'"
        );
        assert_eq!(
            query_ids(&ctx, &exact_match_ids(term)).await,
            expected.to_vec(),
            "exact scan must match current rows for '{term}'"
        );
    }
    for term in ["apricot", "blueberry", "cranberry", "date"] {
        assert_eq!(
            query_ids_in_order(&ctx, &score_order(term)).await,
            query_ids_in_order(
                &ctx,
                &format!(
                    "select id from {base} where text_match(body, '{term}') and id >= 1 \
                 order by text_score(body, '{term}') desc limit 20"
                )
            )
            .await,
            "score-ordered query must match exact after reindex for '{term}'"
        );
    }

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// The planner removes the relevance Sort once it sees the text-search shape.
/// If the executor then refuses to build a text execution plan, the scan must
/// not fall back to file order: ordered text queries need an explicit error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_text_search_without_declared_index_errors_instead_of_unordered() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_ordered_without_index";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    crate::tests::create_table(client.clone(), table_name, builder.build())
        .await
        .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let error = ctx
        .sql(&format!(
            "select id from {base} where text_match(body, 'apple') \
             order by text_score(body, 'apple') desc limit 5"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .expect_err("ordered text search without an index must not run unordered");
    assert!(
        error.to_string().contains("text index is unavailable"),
        "unexpected error: {error}"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// An ordered text query against an indexed table with no active files must
/// return zero rows. The planner has already removed the relevance Sort, so
/// this path must produce an empty plan rather than fall back and fail the
/// ordered-scan guard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_text_search_on_empty_table_returns_no_rows() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_ordered_empty";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();

    let ctx =
        crate::create_lakesoul_session_ctx(client.clone(), &default_args()).unwrap();
    let base = format!("\"lakesoul\".default.{table_name}");
    let batches = ctx
        .sql(&format!(
            "select id from {base} where text_match(body, 'apple') \
             order by text_score(body, 'apple') desc limit 5"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .expect("an empty indexed table must return an empty result, not an error");
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Text DDL must resolve shards through the partition-first layout.  A drop
/// that only matched `{table}/_text_index/` would leave partitioned shards and
/// their objects behind, and a re-declaration would never clear their
/// tombstones.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_and_redeclare_partitioned_text_index_tracks_partition_first_shards() {
    use lakesoul_common::IndexKind;
    use lakesoul_text::TextSplitEntry;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_partitioned_drop_redeclare";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_text_partitioned_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_range_partitions(vec!["dt".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(cdc_partitioned_batch(&[
            (1, "apple one", "insert", "2026-01-01"),
            (2, "banana one", "insert", "2026-01-01"),
            (3, "apple two", "insert", "2026-01-02"),
            (4, "cherry two", "insert", "2026-01-02"),
        ]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let catalog = client.index_catalog::<TextSplitEntry>(IndexKind::Text);
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .unwrap();
    let before = catalog
        .list_shards_under(&table_info.table_path)
        .await
        .unwrap();
    assert_eq!(
        before.len(),
        2,
        "expected one shard per range partition: {before:?}"
    );
    assert!(
        before
            .iter()
            .any(|prefix| { prefix.contains("/dt=2026-01-01/_text_index/body/") }),
        "the index must be partition-first: {before:?}"
    );

    let report = crate::text_index::drop_text_index_for_table(
        &client,
        &table_info,
        &std::collections::HashMap::new(),
        crate::text_index::DropTextIndexOptions {
            columns: vec!["body".to_string()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(report.shards_dropped, before.len());
    assert!(report.declaration_removed);
    assert!(
        catalog
            .list_shards_under(&table_info.table_path)
            .await
            .unwrap()
            .is_empty()
    );
    let tombstones = catalog
        .list_dropped_under(&table_info.table_path)
        .await
        .unwrap();
    assert_eq!(tombstones.len(), before.len(), "{tombstones:?}");
    let dropped_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .unwrap();
    assert!(
        crate::text_index::parse_text_index_from_table_properties(
            &dropped_info.properties
        )
        .unwrap()
        .is_empty()
    );

    crate::text_index::declare_text_index_for_table(
        &client,
        &dropped_info,
        text_configs(),
    )
    .await
    .unwrap();
    assert!(
        catalog
            .list_dropped_under(&table_info.table_path)
            .await
            .unwrap()
            .is_empty(),
        "re-declaration must clear the drop tombstones"
    );
    let redeclared_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        crate::text_index::parse_text_index_from_table_properties(
            &redeclared_info.properties
        )
        .unwrap()
        .len(),
        1
    );
    assert!(catch_up_text_index(&client, table_name).await > 0);
    assert_eq!(
        catalog
            .list_shards_under(&table_info.table_path)
            .await
            .unwrap()
            .len(),
        before.len()
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// A text commit that cannot be resolved must make its shard pending.  Before
/// this regression test, `pending_for_text_column` skipped the shard, so the
/// health gate reported the target caught up and maintenance never retried.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreadable_text_commit_is_pending_not_caught_up() {
    use lakesoul_common::IndexKind;
    use lakesoul_metadata::QueryType;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_target_health_unreadable_commit";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .unwrap();
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let prefix = catalog
        .list_shards_under(&table_info.table_path)
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("indexed text shard");
    {
        let pool = client.pooled_client().lock().await.clone();
        let row = pool
            .query_opt(
                "select shard_id from index_shard \
                 where kind = $1 and index_prefix = $2",
                QueryType::RO,
                &[&IndexKind::Text.as_str(), &prefix],
            )
            .await
            .unwrap()
            .expect("text shard row");
        let shard_id: i64 = row.get(0);
        pool.execute(
            "update index_commit set segments = '{\"broken\": true}'::jsonb \
             where shard_id = $1",
            QueryType::RW,
            &[&shard_id],
        )
        .await
        .unwrap();
    }

    let partition = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap()
        .remove(0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition.partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.pending_shards > 0 && health.pending_files > 0,
        "an unreadable commit must keep its files pending: {health:?}"
    );
    assert!(
        !health.is_caught_up(),
        "an unreadable commit must not satisfy the health gate: {health:?}"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// A committed segment list that no query path can trust (a multi-part build
/// missing a part) must keep its shard pending even under
/// `rebuild_mode = "none"`, and the scheduled repair must replace the malformed
/// layout instead of appending to it.
///
/// The remaining part still records every active data file, so a union-only
/// coverage check reports the shard fully covered; the health gate and
/// maintenance must not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn truncated_text_build_group_is_pending_in_rebuild_none_mode() {
    use lakesoul_common::IndexKind;
    use lakesoul_metadata::QueryType;

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_target_health_truncated_group";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs_with_management("none", 1.0),
        Some("deferred"),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .unwrap();
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let prefix = catalog
        .list_shards_under(&table_info.table_path)
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("indexed text shard");
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("resolved text commit");
    assert_eq!(
        view.segments.len(),
        1,
        "fixture starts from one build group"
    );
    let mut part0 = view.segments[0].clone();
    assert!(
        !part0.data_files.is_empty(),
        "the fixture build must record its file coverage"
    );
    // Rewrite the commit as the first part of a two-part build group.  The
    // published file list still contains every active file, while the second
    // part is missing, so only group-aware validation can detect the gap.
    part0.build_id = "truncated-build".to_string();
    part0.part_index = 0;
    part0.part_count = 2;
    part0.num_docs = part0.num_docs.max(1);
    part0.key_min = Some(0);
    part0.key_max = Some(u64::MAX);
    let truncated = serde_json::to_value(vec![part0]).unwrap();
    {
        let pool = client.pooled_client().lock().await.clone();
        pool.execute(
            "update index_commit set segments = $1 where commit_id = $2",
            QueryType::RW,
            &[&truncated, &view.commit_id],
        )
        .await
        .unwrap();
    }

    let partition = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap()
        .remove(0);
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition.partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.pending_shards > 0 && !health.is_caught_up(),
        "a truncated build group must not satisfy the health gate in rebuild_mode=none: {health:?}"
    );

    let built =
        crate::index_maintenance::build_pending_text_indices_for_table_target_with_options(
            client.clone(),
            table_info.clone(),
            Default::default(),
            "body".to_string(),
            partition.partition_desc.clone(),
        )
        .await
        .unwrap();
    assert!(
        built > 0,
        "maintenance must repair a malformed build-group layout"
    );
    let repaired = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("repaired text commit");
    assert!(
        lakesoul_text::text_split_groups_valid(&repaired.segments),
        "repair must publish a valid build-group layout"
    );
    let health = crate::index_maintenance::text_target_health(
        client.as_ref(),
        &table_info,
        "body",
        &partition.partition_desc,
    )
    .await
    .unwrap();
    assert!(
        health.is_caught_up(),
        "the repaired shard must satisfy the health gate: {health:?}"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// A rebuild that loses its maintenance claim must remove the split objects it
/// uploaded before publication.  The claim fence rejects the commit, so the
/// new splits are unreferenced; leaving them behind would accumulate orphans
/// across worker retries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebuild_with_stale_claim_cleans_uploaded_splits() {
    use lakesoul_metadata::QueryType;
    use lakesoul_metadata::text_maintenance::{TEXT_INDEX_EPOCH, TextMaintenanceRequest};

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_rebuild_stale_claim_cleanup";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(text_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("1");
    create_table_with_text_index_mode(
        client.clone(),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    LakeSoulTable::for_name(table_name)
        .await
        .unwrap()
        .execute_upsert(batch(&[(1, "apple pie"), (2, "banana bread")]))
        .await
        .unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let before = split_count(table_name);
    assert!(before > 0, "the initial build must publish a split");

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .unwrap();
    let partition = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap()
        .remove(0);
    client
        .ensure_text_maintenance(
            &TextMaintenanceRequest::new(
                &table_info.table_id,
                &partition.partition_desc,
                "body",
                partition.version,
                TEXT_INDEX_EPOCH,
                0,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let stale = client
        .claim_text_maintenance(
            "stale-rebuild-test",
            Some(&table_info.table_id),
            1,
            std::time::Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .expect("queued text target must be claimable");
    {
        let pool = client.pooled_client().lock().await.clone();
        let changed = pool
            .execute(
                "update text_maintenance_queue \
                 set lease_until = clock_timestamp() - interval '1 second' \
                 where table_id = $1 and partition_desc = $2 and target = $3 \
                   and lease_owner = $4 and lease_token = $5",
                QueryType::RW,
                &[
                    &table_info.table_id,
                    &stale.partition_desc,
                    &stale.target,
                    &stale.owner,
                    &stale.lease_token,
                ],
            )
            .await
            .unwrap();
        assert_eq!(changed, 1, "the stale lease must be expired");
    }
    let fresh = client
        .claim_text_maintenance(
            "fresh-rebuild-test",
            Some(&table_info.table_id),
            1,
            std::time::Duration::from_secs(30),
        )
        .await
        .unwrap()
        .pop()
        .expect("the expired target must be reclaimable");
    assert_ne!(fresh.lease_token, stale.lease_token);

    let error = crate::text_index::rebuild_text_index_target_for_table_with_claim(
        &client,
        &table_info,
        "body",
        &partition.partition_desc,
        Default::default(),
        stale,
        None,
    )
    .await
    .expect_err("a stale claim must not publish the rebuilt shard");
    let message = error.to_string();
    assert!(
        message.contains("text index rebuild failed"),
        "unexpected rebuild error: {message}"
    );
    assert!(
        message.contains("maintenance publication claim expired or was replaced"),
        "the stale claim must be rejected by the publication fence: {message}"
    );
    assert!(
        split_count(table_name) == before,
        "the rejected rebuild left orphan splits: before={before}, after={}",
        split_count(table_name)
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}
