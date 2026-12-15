// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Repeated vector SQL reads after an update reuse the consumer's locator cache.
//!
//! The contract starts a fresh copy of this test with its cache settings and
//! uses a UUID-named table in a temporary directory.

use std::sync::Arc;

use arrow::array::{Float32Builder, Int64Array, ListBuilder, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use lakesoul_datafusion::cli::CoreArgs;
use lakesoul_datafusion::lakesoul_table::LakeSoulTable;
use lakesoul_datafusion::{
    MetaDataClient, create_lakesoul_session_config,
    create_lakesoul_session_ctx_with_config,
};

const DIM: usize = 8;
const UPDATED_START: i64 = 42;
const UPDATED_END: i64 = UPDATED_START + 64;

fn vector_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "vec",
            DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
            false,
        ),
        Field::new("payload", DataType::Int64, false),
    ]))
}

fn batch(start: i64, end: i64, updated: bool) -> RecordBatch {
    let mut vectors = ListBuilder::new(Float32Builder::new());
    let mut ids = Vec::new();
    let mut payloads = Vec::new();
    for id in start..end {
        ids.push(id);
        payloads.push(if updated { 100_000 + id } else { id });
        for dim in 0..DIM {
            let value = if updated {
                (id - UPDATED_START) as f32 * 0.01
            } else {
                1.0 + ((id * (dim as i64 + 3) + dim as i64 * 97) % 1009) as f32 / 1009.0
            };
            vectors.values().append_value(value);
        }
        vectors.append(true);
    }
    RecordBatch::try_new(
        vector_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(vectors.finish()),
            Arc::new(Int64Array::from(payloads)),
        ],
    )
    .unwrap()
}

fn contains_vector_scan(plan: &dyn ExecutionPlan) -> bool {
    plan.name() == "LakeSoulVectorSearchExec"
        || plan
            .children()
            .iter()
            .any(|child| contains_vector_scan(child.as_ref()))
}

async fn query_rows(ctx: &SessionContext, sql: &str) -> Vec<(i64, i64)> {
    // Replan every query as a SQL client does, rather than reusing one exec.
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert!(contains_vector_scan(plan.as_ref()));
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let payloads = batch
            .column_by_name("payload")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        rows.extend(
            ids.values()
                .iter()
                .copied()
                .zip(payloads.values().iter().copied()),
        );
    }
    rows
}

const CHILD: &str = "LAKESOUL_TEST_VECTOR_READER_REUSE_CHILD";

#[test]
fn updated_table_sql_reuses_locator_namespace() {
    let Some(table_root) = std::env::var_os(CHILD) else {
        let root = tempfile::tempdir().unwrap();
        super::run_isolated_test(
            "vector_reader_reuse::updated_table_sql_reuses_locator_namespace",
            |command| {
                command
                    .env(CHILD, root.path())
                    .env("LAKESOUL_CACHE", "1")
                    .env("LAKESOUL_VECTOR_CACHE", "1")
                    .env("LAKESOUL_VECTOR_SNAPSHOT_CACHE", "1")
                    .env("LAKESOUL_VECTOR_INDEX_ONLY", "1")
                    .env("LAKESOUL_CACHE_SIZE", "64MiB")
                    .env("LAKESOUL_CACHE_PATH", root.path().join("cache"));
            },
        );
        return;
    };
    let table_root = std::path::PathBuf::from(table_root);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let client = Arc::new(MetaDataClient::from_env().await.unwrap());
            let table_name =
                format!("vector_reader_reuse_{}", uuid::Uuid::new_v4().simple());
            let table_ref = format!("\"lakesoul\".default.{table_name}");
            let ctx = create_lakesoul_session_ctx_with_config(
                Arc::clone(&client),
                &CoreArgs::default(),
                create_lakesoul_session_config()
                    .unwrap()
                    .with_batch_size(256),
            )
            .unwrap();
            let vector_option = serde_json::json!([{
                "column": "vec",
                "dim": DIM,
                "nlist": 4,
                "total_bits": 7,
                "metric": "L2",
                "rebuild_mode": "none",
                "gc_enabled": false,
            }])
            .to_string();
            let location = table_root.join("table");
            ctx.sql(&format!(
                "CREATE EXTERNAL TABLE {table_ref} (\
                    id BIGINT NOT NULL PRIMARY KEY, vec FLOAT[] NOT NULL, \
                    payload BIGINT NOT NULL\
                 ) STORED AS LAKESOUL LOCATION '{}' \
                 OPTIONS ('vector_index_columns' '{vector_option}', \
                          'vector_maintenance' '{{\"mode\":\"legacy\"}}', \
                           'hashBucketNum' '1', 'file_format' 'vortex')",
                location.display(),
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
            let info = client
                .get_table_info_by_table_name(&table_name, "default")
                .await
                .unwrap()
                .unwrap();
            assert!(
                !lakesoul_datafusion::vector_maintenance::balanced_policy_enabled(
                    &info.properties
                ),
                "the locator reuse test requires the legacy (non-verified) candidate fallback"
            );
            let table = LakeSoulTable::try_new_with_client_and_table_info(
                Arc::clone(&client),
                info.clone(),
            )
            .await
            .unwrap();
            table
                .execute_upsert(batch(
                    0,
                    lakesoul_io::pk_locator::MIN_INDEX_ROWS as i64 * 2,
                    false,
                ))
                .await
                .unwrap();
            lakesoul_datafusion::vector_maintenance::maintain_verified_vector_indexes(
                &client,
                &info.table_id,
                &["id".to_string()],
                &std::collections::HashMap::new(),
            )
            .await
            .unwrap();
            // A legacy key-only query caches a lazy-capable snapshot. That
            // cache entry must own an exact CID pin even after collect returns;
            // the old executor kept only its parsed shard handle here.
            let catalog = client.vector_index_catalog();
            let initial_prefixes = catalog.list_shards_under(&info.table_path).await.unwrap();
            assert_eq!(initial_prefixes.len(), 1);
            let initial = catalog.resolve(&initial_prefixes[0]).await.unwrap().unwrap();
            ctx.sql("SET lakesoul_vector_search.rerank = 'index'")
                .await.unwrap().collect().await.unwrap();
            let cached_sql = format!(
                "SELECT id FROM {table_ref} ORDER BY array_distance(vec, \
                 ARRAY[0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]) LIMIT 5"
            );
            for _ in 0..2 {
                let plan = ctx.sql(&cached_sql).await.unwrap()
                    .create_physical_plan().await.unwrap();
                assert!(contains_vector_scan(plan.as_ref()));
                let batches = collect(plan, ctx.task_ctx()).await.unwrap();
                assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), 5);
                let pool = client.pooled_client();
                let pooled = pool.lock().await.clone();
                let row = pooled.query_opt(
                    "select count(*) from index_read_lease where kind = 'vector' \
                     and index_prefix = $1 and commit_id = $2 and expires_at > clock_timestamp()",
                    lakesoul_metadata::QueryType::RW,
                    &[&initial_prefixes[0], &initial.commit_id],
                ).await.unwrap().unwrap();
                assert!(row.get::<_, i64>(0) > 0, "legacy cached snapshot must retain its exact commit pin");
            }
            table
                .execute_upsert(batch(UPDATED_START, UPDATED_END, true))
                .await
                .unwrap();
            lakesoul_datafusion::vector_maintenance::maintain_verified_vector_indexes(
                &client,
                &info.table_id,
                &["id".to_string()],
                &std::collections::HashMap::new(),
            )
            .await
            .unwrap();

            let catalog = client.vector_index_catalog();
            let prefixes = catalog.list_shards_under(&info.table_path).await.unwrap();
            assert_eq!(prefixes.len(), 1);
            let view = catalog.resolve(&prefixes[0]).await.unwrap().unwrap();
            assert!(
                view.mutation_head.is_some() && view.mutation_records > 0,
                "the update must retain the mutation chain that forces reader fallback"
            );
            ctx.sql("SET lakesoul_vector_search.nprobe = 4")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let sql = format!(
                "SELECT id, payload FROM {table_ref} \
                 ORDER BY array_distance(vec, ARRAY[0.0, 0.0, 0.0, 0.0, \
                                                    0.0, 0.0, 0.0, 0.0]) LIMIT 5"
            );
            let (_, misses_before) = lakesoul_io::pk_locator::cache_stats();
            for mode in ["index", "exact"] {
                ctx.sql(&format!("SET lakesoul_vector_search.rerank = '{mode}'"))
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let expected = query_rows(&ctx, &sql).await;
                assert_eq!(expected.len(), 5);
                assert!(
                    expected
                        .iter()
                        .any(|(id, _)| (UPDATED_START..UPDATED_END).contains(id)),
                    "{mode} must return an updated key so latest-payload checks are exercised"
                );
                for &(id, payload) in &expected {
                    assert_eq!(
                        payload,
                        if (UPDATED_START..UPDATED_END).contains(&id) {
                            100_000 + id
                        } else {
                            id
                        },
                        "{mode} must read the latest payload for key {id}"
                    );
                }
                let (warm_hits, warm_misses) = lakesoul_io::pk_locator::cache_stats();
                assert!(
                    warm_misses > misses_before,
                    "the fallback must actually build a locator, not silently scan"
                );
                for _ in 0..3 {
                    assert_eq!(query_rows(&ctx, &sql).await, expected);
                }
                let (hits, misses) = lakesoul_io::pk_locator::cache_stats();
                assert!(hits > warm_hits, "{mode} must reuse cached locator entries");
                assert_eq!(
                    misses, warm_misses,
                    "{mode} repeat SQL queries must not allocate new locator namespaces"
                );
            }
            client.drop_table(&table_name, "default").await.unwrap();
        });
}
