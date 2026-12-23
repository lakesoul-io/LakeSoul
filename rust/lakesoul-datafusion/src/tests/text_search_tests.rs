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

use arrow::array::{Float32Array, RecordBatch, StringArray, UInt64Array};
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
    create_cdc_table_with_text_index, create_cdc_table_with_text_index_mode,
    create_table_with_text_index, create_table_with_text_index_mode,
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

    // The write path auto-builds the text index from the new files.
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
    }
    // Three deltas: the latest split is 1/3 of the shard's documents.
    assert_eq!(split_count(table_name), 3, "expected three delta splits");

    // The fourth write pushes stale/fresh over max_delta_ratio=1.0 and the
    // shard is rebuilt from every active file; `delete_term` keeps only the
    // newest version of the row.
    table
        .execute_upsert(batch(&[(1, "elderberry pie")]))
        .await
        .unwrap();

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
async fn sql_text_search_orders_by_bm25() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let table_name = "text_search_sql_order";
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    // A single shard so all documents share one BM25 statistics set: ranking
    // across shards is approximate by design (per-split statistics).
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
    // 6 land in a new delta split, so their score is compared with separate
    // split statistics; the tie between them must still resolve as 5, 6.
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
    assert_eq!(query_ids_in_order(&ctx, &sql).await, vec![2, 3, 5, 6]);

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
        "deferred write must not build the text index inline"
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
        1,
        "CDC writes must rebuild into one exact-cover split"
    );
    assert!(view.segments[0].cdc_visibility_complete);
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op"));
    assert!(
        view.segments[0].covers_exactly_for(&files, Some("op")),
        "rebuilt CDC split must cover the new active file set"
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
    assert_eq!(
        query_ids_and_partitions(&ctx, &search_sql("apple", "dt = '2026-01-02' and "),)
            .await,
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
    assert_eq!(
        query_ids_and_partitions(&ctx, &search_sql("apple", "")).await,
        vec![(5, "2026-01-02".to_string())]
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_cdc_text_index_rebuilds_pending_shards_once() {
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
        "deferred write must not build the CDC text index inline"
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
    assert_eq!(again, 0, "a CDC-covered shard must not be rebuilt again");

    // Update/delete/insert while deferred: no inline index change.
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
    assert!(built > 0, "pending CDC update was not rebuilt");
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
    assert_eq!(view.segments.len(), 1);
    assert!(view.segments[0].cdc_visibility_complete);
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op"));
    assert!(view.segments[0].covers_exactly_for(&files, Some("op")));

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

    // Delete every visible row. The rebuild has no indexable documents, but it
    // must still publish a CDC-covered empty split so pending maintenance stops
    // and the exact-cover fast path can answer with no hits.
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
    assert!(built > 0, "all-delete CDC update must rebuild the shard");
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("empty CDC split must be committed");
    assert_eq!(view.segments.len(), 1);
    assert_eq!(view.segments[0].num_docs, 0);
    assert!(view.segments[0].cdc_visibility_complete);
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op"));
    assert!(
        view.segments[0].covers_exactly_for(&files, Some("op")),
        "empty CDC split must cover every active tombstone file"
    );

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
    assert!(built > 0, "insert after all-delete must rebuild the shard");
    files = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let view = catalog
        .resolve(&prefix)
        .await
        .unwrap()
        .expect("recovered CDC split");
    assert_eq!(view.segments.len(), 1);
    assert_eq!(view.segments[0].num_docs, 1);
    assert_eq!(view.segments[0].cdc_change_column.as_deref(), Some("op"));
    assert!(view.segments[0].covers_exactly_for(&files, Some("op")));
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
