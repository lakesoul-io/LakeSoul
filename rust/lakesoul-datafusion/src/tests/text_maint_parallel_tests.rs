// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul Contributors

//! Failure isolation for multi-bucket text-index maintenance.
//!
//! A maintenance round builds every hash-bucket shard independently (on its
//! own OS thread once more than one shard is due).  One shard's CAS conflict or
//! panic must not discard the commits, mutation sidecars or visible rows of
//! its healthy siblings, and the next maintenance round must converge the
//! table to an exact, fully covered index.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow::array::{RecordBatch, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::context::SessionContext;
use lakesoul_common::IndexKind;
use lakesoul_io::config::{
    LakeSoulIOConfigBuilder, OPTION_KEY_CDC_COLUMN, OPTION_KEY_STABLE_SORT,
};
use lakesoul_io::index::prefix::shard_index_prefix;
use lakesoul_metadata::{DaoType, MetaDataClient, PARAM_DELIM, QueryType};
use lakesoul_metadata_proto::entity::TableInfo;

use crate::cli::CoreArgs;
use crate::lakesoul_table::LakeSoulTable;
use crate::tests::{catch_up_text_index, create_cdc_table_with_text_index_mode};

const TABLE_NAME_CAS: &str = "text_maint_par_cas_iso";
const TABLE_NAME_PANIC: &str = "text_maint_par_panic_iso";

fn cdc_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
    ]))
}

fn cdc_batch(rows: &[(u64, String, String)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _, _)| *id).collect();
    let bodies: Vec<&str> = rows.iter().map(|(_, body, _)| body.as_str()).collect();
    let ops: Vec<&str> = rows.iter().map(|(_, _, op)| op.as_str()).collect();
    RecordBatch::try_new(
        cdc_schema(),
        vec![
            Arc::new(UInt64Array::from(ids)),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(ops)),
        ],
    )
    .unwrap()
}

fn partitioned_cdc_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("body", DataType::Utf8, true),
        Field::new("op", DataType::Utf8, true),
        Field::new("dt", DataType::Utf8, false),
    ]))
}

fn partitioned_cdc_batch(rows: &[(u64, &str, &str, &str)]) -> RecordBatch {
    let ids: Vec<u64> = rows.iter().map(|(id, _, _, _)| *id).collect();
    let bodies: Vec<&str> = rows.iter().map(|(_, body, _, _)| *body).collect();
    let ops: Vec<&str> = rows.iter().map(|(_, _, op, _)| *op).collect();
    let partitions: Vec<&str> = rows.iter().map(|(_, _, _, dt)| *dt).collect();
    RecordBatch::try_new(
        partitioned_cdc_schema(),
        vec![
            Arc::new(UInt64Array::from(ids)),
            Arc::new(StringArray::from(bodies)),
            Arc::new(StringArray::from(ops)),
            Arc::new(StringArray::from(partitions)),
        ],
    )
    .unwrap()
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

fn file_count(root: &std::path::Path) -> usize {
    let mut count = 0usize;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                count += 1;
            }
        }
    }
    count
}

fn mutation_sidecar_count(table_name: &str) -> usize {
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

/// State of a four-bucket CDC table after two pending write rounds.
struct TwoRoundShards {
    client: Arc<MetaDataClient>,
    table_name: &'static str,
    table_info: TableInfo,
    partition_desc: String,
    prefixes: BTreeMap<u32, String>,
    touched: Vec<u32>,
    fault_bucket: u32,
    fault_prefix: String,
}

impl TwoRoundShards {
    async fn cleanup(self) {
        let _ = self.client.drop_table(self.table_name, "default").await;
        clean_table_dir(self.table_name);
    }
}

async fn prepare_two_round_case(
    client: &Arc<MetaDataClient>,
    table_name: &'static str,
) -> TwoRoundShards {
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        Arc::clone(client),
        table_name,
        builder.build(),
        &text_configs(),
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();

    // Base round: 60 rows spread over four buckets, one split per bucket.
    let base_rows: Vec<(u64, String, String)> = (1u64..=60)
        .map(|id| (id, "apple base".to_string(), "insert".to_string()))
        .collect();
    table.execute_upsert(cdc_batch(&base_rows)).await.unwrap();
    assert!(catch_up_text_index(client, table_name).await > 0);
    assert_eq!(
        split_count(table_name),
        4,
        "the base round must publish one split per hash bucket"
    );
    assert_eq!(mutation_sidecar_count(table_name), 0);

    let files_before: HashSet<String> = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap()
        .into_iter()
        .collect();

    // Round 2 updates key 1 and inserts 12 new keys.  With four buckets the
    // new data files must reach at least two shards, so one shard can fail
    // while siblings still have a real delta to commit.
    let mut round2: Vec<(u64, String, String)> =
        vec![(1, "apple updated".to_string(), "update".to_string())];
    for id in 100u64..=111 {
        round2.push((id, format!("cherry new{id}"), "insert".to_string()));
    }
    table.execute_upsert(cdc_batch(&round2)).await.unwrap();

    let files_after = client
        .get_data_files_by_table_name(table_name, "default")
        .await
        .unwrap();
    let mut files_by_bucket: BTreeMap<u32, Vec<String>> = BTreeMap::new();
    for file in &files_after {
        let bucket =
            lakesoul_io::helpers::extract_hash_bucket_id(file).expect("bucket id");
        files_by_bucket
            .entry(bucket)
            .or_default()
            .push(file.clone());
    }
    let prefixes: BTreeMap<u32, String> = files_by_bucket
        .iter()
        .map(|(bucket, files)| {
            (*bucket, shard_index_prefix(files, IndexKind::Text, "body"))
        })
        .collect();
    let touched: Vec<u32> = files_by_bucket
        .iter()
        .filter(|(_, files)| files.iter().any(|file| !files_before.contains(file)))
        .map(|(bucket, _)| *bucket)
        .collect();
    assert!(
        touched.len() >= 2,
        "round 2 must touch at least two buckets, touched={touched:?}"
    );
    let fault_bucket = *touched.first().expect("at least two touched buckets");
    let fault_prefix = prefixes
        .get(&fault_bucket)
        .expect("fault bucket prefix")
        .clone();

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

    TwoRoundShards {
        client: Arc::clone(client),
        table_name,
        table_info,
        partition_desc,
        prefixes,
        touched,
        fault_bucket,
        fault_prefix,
    }
}

async fn assert_visible_matches_exact(case: &TwoRoundShards) {
    let ctx =
        crate::create_lakesoul_session_ctx(Arc::clone(&case.client), &default_args())
            .unwrap();
    let base = format!("\"lakesoul\".default.{}", case.table_name);
    let expected: Vec<(&str, Vec<u64>)> = vec![
        ("apple", (1u64..=60).collect()),
        ("base", (2u64..=60).collect()),
        ("cherry", (100u64..=111).collect()),
        ("updated", vec![1]),
    ];
    for (term, expected_ids) in expected {
        let indexed = format!(
            "select id from {base} where text_match(body, '{term}') order by id limit 200"
        );
        let exact = format!(
            "select id from {base} where text_match(body, '{term}') and id >= 1 \
             order by id limit 200"
        );
        let got = query_ids(&ctx, &indexed).await;
        let got_exact = query_ids(&ctx, &exact).await;
        assert_eq!(
            got, expected_ids,
            "visible rows for '{term}' must stay exact after a shard failure"
        );
        assert_eq!(
            got, got_exact,
            "indexed and exact fallback rows for '{term}' must agree"
        );
    }
}

async fn assert_health(case: &TwoRoundShards, caught_up: bool, pending_shards: usize) {
    let health = crate::index_maintenance::text_target_health(
        case.client.as_ref(),
        &case.table_info,
        "body",
        &case.partition_desc,
    )
    .await
    .unwrap();
    assert_eq!(
        health.is_caught_up(),
        caught_up,
        "unexpected health after partial/retried maintenance: {health:?}"
    );
    assert_eq!(
        health.pending_shards, pending_shards,
        "unexpected pending shard count: {health:?}"
    );
}

/// After one shard fails, every other touched shard must have published its
/// delta; the failed shard must remain at the base version with no leaked
/// mutation sidecar.
async fn assert_failed_round_state(case: &TwoRoundShards) {
    let catalog = case
        .client
        .index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    for (bucket, prefix) in &case.prefixes {
        let view = catalog
            .resolve(prefix)
            .await
            .unwrap()
            .expect("base commit must exist");
        if !case.touched.contains(bucket) {
            assert_eq!(
                view.version, 1,
                "untouched bucket {bucket} must stay at its base commit"
            );
            assert!(!view.segments.is_empty());
        } else if *bucket == case.fault_bucket {
            assert_eq!(
                view.version, 1,
                "failed bucket {bucket} must stay at the base commit"
            );
            assert_eq!(
                view.segments.len(),
                1,
                "failed bucket {bucket} must not publish a delta split"
            );
            assert!(
                view.mutation_head.is_none() && view.mutation_records == 0,
                "failed bucket {bucket} must not publish a mutation chain"
            );
        } else {
            assert_eq!(
                view.version, 2,
                "healthy bucket {bucket} must publish its delta commit"
            );
            assert_eq!(
                view.segments.len(),
                2,
                "healthy bucket {bucket} must keep base + delta splits"
            );
            assert_eq!(
                view.mutation_records, 1,
                "healthy bucket {bucket} must publish its mutation record"
            );
            assert!(
                view.mutation_head.is_some(),
                "healthy bucket {bucket} must publish its mutation sidecar head"
            );
        }
    }
    assert_eq!(
        split_count(case.table_name),
        4 + case.touched.len() - 1,
        "only healthy touched shards may add splits"
    );
    assert_eq!(
        mutation_sidecar_count(case.table_name),
        case.touched.len() - 1,
        "a failed shard must clean its unreferenced sidecar while healthy siblings keep theirs"
    );
    assert_health(case, false, 1).await;
}

/// After a retry, every touched shard must be at version 2 and caught up.
async fn assert_recovered_state(case: &TwoRoundShards) {
    let catalog = case
        .client
        .index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    for (bucket, prefix) in &case.prefixes {
        let view = catalog
            .resolve(prefix)
            .await
            .unwrap()
            .expect("base commit must exist");
        if case.touched.contains(bucket) {
            assert_eq!(
                view.version, 2,
                "bucket {bucket} must converge to version 2 after the retry"
            );
            assert_eq!(
                view.segments.len(),
                2,
                "bucket {bucket} must keep base + delta splits after the retry"
            );
            assert_eq!(
                view.mutation_records, 1,
                "bucket {bucket} must publish its mutation record after the retry"
            );
            assert!(view.mutation_head.is_some());
        } else {
            assert_eq!(
                view.version, 1,
                "untouched bucket {bucket} must not be rewritten by the retry"
            );
        }
    }
    assert_eq!(
        split_count(case.table_name),
        4 + case.touched.len(),
        "the retry must add exactly the missing split(s)"
    );
    assert_eq!(
        mutation_sidecar_count(case.table_name),
        case.touched.len(),
        "every touched shard must retain exactly one mutation sidecar"
    );
    assert_health(case, true, 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cdc_multi_bucket_cas_failure_is_isolated_to_its_shard() {
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let case = prepare_two_round_case(&client, TABLE_NAME_CAS).await;

    crate::text_index::test_faults::fail_next_text_delta_commits(&case.fault_prefix, 1);
    let error = crate::index_maintenance::build_pending_indices(
        Arc::clone(&case.client),
        case.table_name,
        "default",
    )
    .await
    .expect_err("the injected CAS conflict must fail the maintenance round");
    let message = error.to_string();
    assert!(
        message.contains("text index build failed for column 'body'"),
        "unexpected aggregated CAS failure: {message}"
    );
    assert!(
        message.contains("failed to commit CDC text delta"),
        "unexpected CAS failure detail: {message}"
    );
    assert!(
        message.contains(&format!("bucket {}", case.fault_bucket)),
        "the failing bucket must be identified: {message}"
    );

    assert_failed_round_state(&case).await;
    assert_visible_matches_exact(&case).await;

    // Retrying without the fault publishes only the failed delta.
    assert!(catch_up_text_index(&case.client, case.table_name).await > 0);
    assert_recovered_state(&case).await;
    assert_visible_matches_exact(&case).await;

    case.cleanup().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cdc_multi_bucket_shard_panic_is_isolated_and_reported() {
    let available = std::thread::available_parallelism()
        .map(|parallelism| parallelism.get())
        .unwrap_or(1);
    let configured = std::env::var("LAKESOUL_TEXT_MAINT_JOBS")
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok());
    if configured.unwrap_or(available) <= 1 {
        eprintln!(
            "skipping shard-panic isolation: maintenance runs serially on this host/config"
        );
        return;
    }

    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let case = prepare_two_round_case(&client, TABLE_NAME_PANIC).await;

    crate::text_index::test_faults::panic_next_text_shard_build(&case.fault_prefix, 1);
    let error = crate::index_maintenance::build_pending_indices(
        Arc::clone(&case.client),
        case.table_name,
        "default",
    )
    .await
    .expect_err("the injected shard panic must be reported as a maintenance error");
    let message = error.to_string();
    assert!(
        message.contains("shard build panicked"),
        "the panic must be surfaced as an aggregated error: {message}"
    );
    assert!(
        message.contains("injected text shard build panic"),
        "the panic payload must be preserved: {message}"
    );
    assert!(
        message.contains(&format!("bucket {}", case.fault_bucket)),
        "the panicking bucket must be identified: {message}"
    );

    assert_failed_round_state(&case).await;
    assert_visible_matches_exact(&case).await;

    assert!(catch_up_text_index(&case.client, case.table_name).await > 0);
    assert_recovered_state(&case).await;
    assert_visible_matches_exact(&case).await;

    case.cleanup().await;
}

/// Idle retention sweep: write-triggered GC is amortized across shard builds
/// and only cleans the triggering shard, so after several rebuilds old
/// generations can remain on disk even after their grace expires.  The unified
/// maintenance sweep must reclaim them for every shard without any new write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_gc_sweep_reclaims_all_shards_without_new_writes() {
    let table_name = "text_maint_gc_idle_sweep";
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let mut configs = text_configs();
    configs[0].management.gc_grace_seconds = 1;
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(cdc_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4")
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
    let rows: Vec<(u64, String, String)> = (1..=32)
        .map(|id| (id, format!("alpha row {id}"), "insert".to_string()))
        .collect();
    table.execute_upsert(cdc_batch(&rows)).await.unwrap();
    assert!(catch_up_text_index(&client, table_name).await > 0);
    let active_splits = split_count(table_name);
    assert!(
        active_splits >= 1,
        "base build must publish at least one split"
    );

    // Two manual rebuilds create two superseded generations.  With the
    // one-second grace neither write-triggered GC can reclaim them yet.
    let pk = vec!["id".to_string()];
    for _ in 0..2 {
        crate::text_index::rebuild_text_index(
            client.as_ref(),
            table_name,
            "default",
            &pk,
            Default::default(),
        )
        .await
        .unwrap();
    }
    let retained_before = split_count(table_name);
    assert!(
        retained_before >= active_splits * 2,
        "rebuilds must leave superseded generations retained until the sweep: {retained_before} vs active {active_splits}"
    );

    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let scanned = crate::index_maintenance::gc_text_index_table_with_options(
        Arc::clone(&client),
        table_info,
        Default::default(),
    )
    .await
    .unwrap();
    assert!(scanned > 0, "the sweep must scan the table's shards");
    let retained_after = split_count(table_name);
    assert_eq!(
        retained_after, active_splits,
        "the idle sweep must reclaim every superseded generation and keep the current one ({retained_before} -> {retained_after}, active {active_splits})"
    );

    let ctx =
        crate::create_lakesoul_session_ctx(Arc::clone(&client), &default_args()).unwrap();
    let sql = format!(
        "select id from \"lakesoul\".default.{table_name} \
         where text_match(body, 'alpha') order by text_score(body, 'alpha') desc limit 100"
    );
    let ids = query_ids(&ctx, &sql).await;
    assert_eq!(
        ids.len(),
        32,
        "all live rows must remain searchable after GC"
    );

    // Remove every active data file while leaving the index ledger rows in
    // place (a TRUNCATE/whole-table delete removes commits before the periodic
    // sweep).  The sweep must still visit those shards instead of returning 0
    // because there are no active files to derive prefixes from.
    crate::text_index::rebuild_text_index(
        client.as_ref(),
        table_name,
        "default",
        &pk,
        Default::default(),
    )
    .await
    .unwrap();
    let retained_without_files = split_count(table_name);
    assert!(
        retained_without_files > active_splits,
        "rebuild must leave a superseded generation to sweep"
    );
    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    {
        let pool = client.pooled_client().lock().await.clone();
        pool.execute(
            "delete from public.partition_info where table_id = $1",
            QueryType::RW,
            &[&table_info.table_id],
        )
        .await
        .unwrap();
    }
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    let scanned_without_files =
        crate::index_maintenance::gc_text_index_table_with_options(
            Arc::clone(&client),
            table_info,
            Default::default(),
        )
        .await
        .unwrap();
    assert!(
        scanned_without_files > 0,
        "GC must enumerate catalog shards even when no active files remain"
    );
    assert_eq!(
        split_count(table_name),
        active_splits,
        "the sweep must still reclaim superseded generations with no active files"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}

/// Dropping a partition through the real metadata DAO does two things that
/// the old direct-SQL GC test could not exercise: `clean_for_partition`
/// removes the shard rows, and text objects have to remain discoverable long
/// enough for the background sweep to reclaim them.  The sweep must find the
/// tombstone, delete the objects and release the prefix for future use while
/// leaving the other partition's index untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_partition_text_objects_are_reclaimed_through_real_cleanup() {
    let table_name = "text_maint_drop_partition_gc";
    let client = Arc::new(MetaDataClient::from_env().await.unwrap());
    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);

    let mut configs = text_configs();
    configs[0].management.gc_grace_seconds = 0;
    let builder = LakeSoulIOConfigBuilder::new()
        .with_schema(partitioned_cdc_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_range_partitions(vec!["dt".to_string()])
        .with_hash_bucket_num("1")
        .with_option(OPTION_KEY_CDC_COLUMN, "op")
        .with_option(OPTION_KEY_STABLE_SORT, "true");
    create_cdc_table_with_text_index_mode(
        Arc::clone(&client),
        table_name,
        builder.build(),
        &configs,
        Some("deferred"),
    )
    .await
    .unwrap();
    let table = LakeSoulTable::for_name(table_name).await.unwrap();
    table
        .execute_upsert(partitioned_cdc_batch(&[
            (1, "apple pie", "insert", "2026-01-01"),
            (2, "banana bread", "insert", "2026-01-01"),
            (3, "cherry cake", "insert", "2026-01-02"),
            (4, "date tart", "insert", "2026-01-02"),
        ]))
        .await
        .unwrap();
    assert!(
        catch_up_text_index(&client, table_name).await > 0,
        "both partitions must publish text shards"
    );

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("table info");
    let catalog = client.index_catalog::<lakesoul_text::TextSplitEntry>(IndexKind::Text);
    let shards_before: HashSet<String> = catalog
        .list_shards_under(&table_info.table_path)
        .await
        .unwrap()
        .into_iter()
        .collect();
    let partitions = client
        .get_all_partition_info(&table_info.table_id)
        .await
        .unwrap();
    let dropped_desc = partitions
        .iter()
        .map(|partition| partition.partition_desc.clone())
        .find(|desc| desc.contains("2026-01-01"))
        .expect("partition to drop");
    let remaining_desc = partitions
        .iter()
        .map(|partition| partition.partition_desc.clone())
        .find(|desc| desc.contains("2026-01-02"))
        .expect("partition to keep");
    let dropped_prefixes: HashSet<String> = shards_before
        .iter()
        .filter(|prefix| prefix.contains(&format!("/{dropped_desc}/")))
        .cloned()
        .collect();
    assert!(
        !dropped_prefixes.is_empty(),
        "expected text shards under {dropped_desc}: {shards_before:?}"
    );
    let table_root = std::env::current_dir()
        .unwrap()
        .join("default")
        .join(table_name);
    let dropped_index_dir = table_root.join(&dropped_desc).join("_text_index");
    let dropped_files_before = file_count(&dropped_index_dir);
    assert!(dropped_files_before > 0);

    let dropped = client
        .execute_update_raw(
            DaoType::DeletePartitionInfoByTableIdAndPartitionDesc as i32,
            [table_info.table_id.as_str(), dropped_desc.as_str()].join(PARAM_DELIM),
        )
        .await
        .unwrap();
    assert_eq!(dropped, 1, "the partition row must be deleted");

    let shards_after_drop: HashSet<String> = catalog
        .list_shards_under(&table_info.table_path)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert!(
        dropped_prefixes
            .iter()
            .all(|prefix| !shards_after_drop.contains(prefix)),
        "clean_for_partition must remove the dropped shard rows"
    );
    let tombstones: HashSet<String> = catalog
        .list_dropped_with_reason_under(&table_info.table_path, "drop_partition")
        .await
        .unwrap()
        .into_iter()
        .collect();
    for prefix in &dropped_prefixes {
        assert!(
            tombstones.contains(prefix),
            "clean_for_partition must register {prefix} for object GC: {tombstones:?}"
        );
    }
    assert_eq!(
        file_count(&dropped_index_dir),
        dropped_files_before,
        "the partition drop itself leaves object cleanup to GC"
    );

    let table_info = client
        .get_table_info_by_table_name(table_name, "default")
        .await
        .unwrap()
        .expect("fresh table info");
    let table_path = table_info.table_path.clone();
    let scanned = crate::index_maintenance::gc_text_index_table_with_options(
        Arc::clone(&client),
        table_info,
        Default::default(),
    )
    .await
    .unwrap();
    assert!(
        scanned >= dropped_prefixes.len(),
        "the GC sweep must visit every dropped prefix"
    );
    assert_eq!(
        file_count(&dropped_index_dir),
        0,
        "all dropped-partition index objects must be reclaimed"
    );
    assert!(
        catalog
            .list_dropped_with_reason_under(&table_path, "drop_partition")
            .await
            .unwrap()
            .is_empty(),
        "after object cleanup the prefix must be released for a future partition"
    );
    assert!(
        shards_after_drop
            .iter()
            .any(|prefix| !dropped_prefixes.contains(prefix)),
        "the remaining partition's shards must stay in the catalog"
    );
    assert!(
        file_count(&table_root.join(&remaining_desc).join("_text_index")) > 0,
        "the remaining partition's index objects must stay on disk"
    );

    let _ = client.drop_table(table_name, "default").await;
    clean_table_dir(table_name);
}
