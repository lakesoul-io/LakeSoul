// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Distributed execution over real LakeSoul tables.
//!
//! Each integration test boots three in-process gRPC workers sharing the
//! coordinator's object-store configuration, creates append-only LakeSoul
//! tables through the metadata catalog, writes parquet files via the normal
//! upsert path, and runs scan/filter/aggregate/join SQL on a distributed
//! session. Results are asserted against a single-node session, and
//! `EXPLAIN ANALYZE` output is asserted to contain distributed stages and
//! network metrics rather than merely observing speedups.
//!
//! # Merge-on-read comparison matrix
//!
//! Covered here: append-only scans, primary-key tables with several versions
//! of the same keys across files, a scan that is a single merge work unit and
//! one that is several (distributed union), range partitions, hash buckets,
//! CDC delete tombstones, filter pushdown, projections, `ORDER BY`/`LIMIT`,
//! hash `GROUP BY` after the scan, queries running while upserts commit, and
//! a plan-only matrix that pins which of the four table shapes
//! (primary key × range partition) the distributed planner distributes at all
//! (`test_distribution_matrix_by_table_shape`).
//!
//! Beyond matching a single-node session, the correctness tests prove remote
//! execution and exact semantics, not just results:
//!
//! - a CDC table with range partitions whose merge runs on the workers and
//!   whose non-key filters must not resurrect stale versions or drop deleted
//!   keys, projecting value columns (plus one exact full-projection query)
//!   (`test_remote_cdc_merge_with_non_key_filter`);
//! - several hash buckets behind a composite primary key, with the same key
//!   updated across three files, run with five workers (the bucket units
//!   spread over the merge tasks, beyond one per range) and with two (packed
//!   into one merge per worker), with parallel local bucket lanes
//!   (`test_multi_bucket_composite_pk_merge_on_workers`);
//! - one populated range partition holding several buckets, and a table
//!   without range columns holding several buckets, which run on several
//!   workers instead of staying on the coordinator
//!   (`test_single_partition_bucket_units_run_on_workers`);
//! - ordered Top-K / `LIMIT` / `OFFSET` over several merge work units,
//!   compared in output order (the shared `assert_batches_eq` sorts rows,
//!   which cannot catch a wrong global order)
//!   (`test_remote_topk_limit_offset_keeps_output_order`);
//! - a query keeping the file set it captured at planning time across commits
//!   landing while its workers run, with deterministic barriers
//!   (`test_a_query_keeps_the_file_set_it_captured`);
//! - Parquet and Vortex scans narrowed to the columns a query reads, filtered
//!   on columns past the end of that projection (TPC-H q16/q19 shapes)
//!   (`test_filters_past_the_scan_projection_run_on_workers`);
//! - a scalar aggregate subquery over split Parquet and Vortex scans (TPC-H
//!   q22 shape), partial where the scan runs and final exactly once, under
//!   the default and the forced-splitting configuration
//!   (`test_scalar_subquery_aggregates_once_over_split_scans`);
//! - global Top-K, windows and ordered aggregations over split scans, which
//!   must keep every operator's input distribution and ordering in each stage
//!   (`test_split_scans_keep_operator_input_requirements`);
//! - merge-on-read inputs large enough for DataFusion to byte-split, which
//!   must stay one sorted stream each, with each merge in one task
//!   (`test_merge_inputs_stay_sorted_streams`);
//! - the failure tests below also assert that a failed query drains its tasks
//!   from the workers and that the system recovers once the fault is removed.
//!
//! # Failure paths
//!
//! Covered: a worker that cannot build a session for a task fails the query
//! within a bounded time, instead of hanging or of the coordinator answering
//! without it — also with `fallback_to_local = true`, where a failed execution
//! must surface as an error rather than a silent local rerun. The test pins
//! the injection from the worker side - it asserts the worker that cannot
//! serve was really handed a task - so a query that failed for some other
//! reason cannot pass for the injected failure. Failed queries drain their
//! tasks from the healthy workers within bounded time, and a fault injected
//! through the object store recovers once it is removed
//! (`test_a_failing_read_cleans_up_tasks_and_recovers`). The transfer-level
//! break itself is the library's own `tests/error_propagation.rs` and a read
//! that breaks after progress is
//! `test_a_read_failing_after_progress_fails_distributed_query`. The
//! large-table cancellation test additionally cancels queries with
//! aggregating, joining and sorting head stages by dropping the stream right
//! after the workers' task counters show a dispatch, before it is ever
//! polled.
//!
//! Not covered by this suite, deliberately:
//!
//! - *a worker lost partway through a query*: a worker that only starts
//!   rejecting after the first task it serves cannot be injected
//!   deterministically, because whether it is asked for a second task at all is
//!   the library's assignment. Measured over five runs of a 32-file shuffling
//!   query with four workers, one asked it exactly once, and the assignment
//!   races the query's own failure, so widening the table moves the flake
//!   instead of removing it;
//! - *metadata becoming unavailable during a running query*: the object store
//!   has a seam (`RuntimeEnv::register_object_store`, which
//!   `test_a_read_failing_after_progress_fails_distributed_query` uses) while
//!   the metadata client has none, so nothing can interrupt it mid-query;
//! - *compacted + uncompacted files in one partition*: this build has no
//!   Rust-side compaction entry point (the compaction service lives in the
//!   Spark integration), so the mix cannot be produced here;
//! - *schema evolution and default-column filling across files*: writing a
//!   narrower batch into a wider table needs a narrower declared schema,
//!   which the upsert path does not offer, so this suite cannot produce the
//!   state. The append-only scan leaf over such files is pinned by
//!   `lakesoul-io`'s `append_only_leaf` test, and the nullability half of the
//!   merge path — a logically non-null column kept non-null while merging
//!   files that lack it — by `catalog`/`merge` unit tests instead.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use arrow::array::{ArrayRef, BinaryArray, Int32Array, Int64Array};
use arrow::record_batch::RecordBatch;
use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::memory::{
    DataSourceExec, MemoryCatalogProvider, MemorySchemaProvider,
};
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::error::DataFusionError;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::sanity_checker::check_plan_sanity;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::{Distribution, ExecutionPlan, collect, execute_stream};
use datafusion::prelude::SessionContext;
use datafusion_distributed::grpc::{GetTaskProgressRequest, ObservabilityServiceClient};
use datafusion_distributed::{
    DistributedExec, DistributedExt, DistributedLeafExec, NetworkBoundaryExt, Stage,
    Worker, display_plan_ascii,
};
use datafusion_distributed_iceberg_test_tools::FixtureCatalog;
use futures::StreamExt;
use iceberg::TableIdent;
use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use lakesoul_io::config::{LakeSoulIOConfig, LakeSoulIOConfigBuilder};
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_io::helpers::extract_hash_bucket_id;
use lakesoul_io::physical_plan::{LakeSoulScanExec, MergeParquetExec};
use lakesoul_metadata::{MetaDataClient, MetaDataClientRef};
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use tokio::runtime::Runtime;
use tokio::task::JoinSet;
use tokio_stream::wrappers::TcpListenerStream;
use vortex_datafusion::VortexSource;

use crate::distributed::locality::LocalityOptions;
use crate::distributed::{
    DistributedOptions, LakeSoulWorkerOptions, StaticWorkerResolver,
    WorkerAdmissionConfig, WorkerDiscovery,
};
use crate::federation::external_file::{
    ExternalFileSpec, ExternalFileStoreConfig, ExternalFileTableProvider,
};
use crate::federation::iceberg::iceberg_table_provider;
use crate::session::{
    ExecutionMemoryArgs, LakeSoulSessionFactory, LakeSoulSessionOptions,
};
use crate::tests::{
    assert_batches_eq, assert_batches_eq_ordered, cdc_batch, create_cdc_table,
    create_cdc_table_with_range_partitions, create_table_with_file_format,
};
use crate::{Result, cli::CoreArgs};

const WORKER_COUNT: usize = 3;

/// Global suffix keeping per-test table names unique (metadata is only
/// cleaned once per test binary run).
static TABLE_SUFFIX: AtomicU64 = AtomicU64::new(0);

/// Serializes the metadata-heavy distributed tests.
///
/// These tests create independent metadata clients and connection pools, so
/// running them all in parallel can exhaust the local PostgreSQL connection
/// budget (SQLSTATE 53300) and make unrelated tests fail.
static DISTRIBUTED_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

pub(crate) fn run_distributed_test<F>(future: F)
where
    F: std::future::Future<Output = Result<()>>,
{
    let _serialized = DISTRIBUTED_TEST_LOCK.lock();
    Runtime::new().unwrap().block_on(future).unwrap();
}

/// Creates a table pinned to Parquet.
///
/// Parquet scan leaves are serialized by `datafusion-proto` itself, which is
/// what the general distributed tests below exercise; the vortex tests at the
/// end of this module cover the scan leaf that needs the registered vortex
/// codec instead.
async fn create_distributed_table(
    client: MetaDataClientRef,
    table_name: &str,
    config: LakeSoulIOConfig,
) -> Result<()> {
    create_table_with_file_format(client, table_name, config, PhysicalFormat::Parquet)
        .await
}

/// Spawns `workers` in-process LakeSoul workers on free ports and returns
/// their `http://127.0.0.1:<port>` URLs.
pub(crate) async fn spawn_workers(workers: usize) -> (Vec<String>, JoinSet<()>) {
    let mut urls = Vec::new();
    let mut join_set = JoinSet::new();
    for _ in 0..workers {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        urls.push(format!("http://127.0.0.1:{port}"));
        let options = LakeSoulWorkerOptions {
            core_args: CoreArgs::default(),
            memory_pool: ExecutionMemoryArgs::default().create_pool(),
            memory_monitor: None,
            admission: Default::default(),
            status_heartbeat_interval: std::time::Duration::from_secs(1),
        };
        join_set.spawn(async move {
            crate::distributed::spawn_lakesoul_worker(&options, listener)
                .await
                .unwrap();
        });
    }
    (urls, join_set)
}

/// Spawns in-process LakeSoul workers with caller-supplied options and returns
/// their URLs and `Worker` handles, so tests can configure admission and
/// inspect admission stats.
pub(crate) async fn spawn_workers_with_options(
    options: Vec<LakeSoulWorkerOptions>,
) -> (Vec<String>, Vec<Worker>, JoinSet<()>) {
    let mut urls = Vec::with_capacity(options.len());
    let mut handles = Vec::with_capacity(options.len());
    let mut join_set = JoinSet::new();
    for options in options {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        urls.push(format!("http://127.0.0.1:{port}"));
        let worker = crate::distributed::lakesoul_worker(&options).unwrap();
        handles.push(worker.clone());
        join_set.spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(worker.into_worker_server())
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
    }
    (urls, handles, join_set)
}

fn distributed_factory(
    client: MetaDataClientRef,
    worker_urls: Vec<String>,
    fallback_to_local: bool,
) -> Result<LakeSoulSessionFactory> {
    distributed_factory_with(client, worker_urls, WORKER_COUNT, fallback_to_local)
}

/// Like [`distributed_factory`], with an explicit task/partition target.
fn distributed_factory_with(
    client: MetaDataClientRef,
    worker_urls: Vec<String>,
    target_partitions: usize,
    fallback_to_local: bool,
) -> Result<LakeSoulSessionFactory> {
    distributed_factory_sized(
        client,
        worker_urls,
        target_partitions,
        Some(1),
        fallback_to_local,
    )
}

/// Like [`distributed_factory_with`], with an explicit
/// `bytes_per_partition` (`None` keeps the library default).
pub(crate) fn distributed_factory_sized(
    client: MetaDataClientRef,
    worker_urls: Vec<String>,
    target_partitions: usize,
    bytes_per_partition: Option<usize>,
    fallback_to_local: bool,
) -> Result<LakeSoulSessionFactory> {
    Ok(
        LakeSoulSessionFactory::new(client, &CoreArgs::default())?.with_distributed(
            DistributedOptions {
                discovery: WorkerDiscovery::Static(worker_urls),
                fallback_to_local,
                target_partitions,
                bytes_per_partition,
                max_tasks_per_stage: 0,
                max_tasks_per_query: 0,
                locality: None,
            },
        ),
    )
}

fn single_node_factory(client: MetaDataClientRef) -> Result<LakeSoulSessionFactory> {
    LakeSoulSessionFactory::new(client, &CoreArgs::default())
}

fn t1_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("part", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
    ]))
}

fn t2_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("part", DataType::Int32, false),
        Field::new("c", DataType::Int32, false),
    ]))
}

fn batch(schema: SchemaRef, part: Vec<i32>, value: Vec<i32>) -> RecordBatch {
    let part: ArrayRef = Arc::new(Int32Array::from(part));
    let value: ArrayRef = Arc::new(Int32Array::from(value));
    RecordBatch::try_new(schema, vec![part, value]).unwrap()
}

/// Creates two append-only (no primary key) range-partitioned tables and
/// writes one file per partition value; three partitions fan out to three
/// workers with `bytes_per_partition = 1`. Returns the table names.
pub(crate) async fn seed_tables(client: MetaDataClientRef) -> Result<(String, String)> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let t1_name = format!("distributed_t1_{suffix}");
    let t2_name = format!("distributed_t2_{suffix}");

    create_distributed_table(
        client.clone(),
        &t1_name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(t1_schema())
            .with_range_partitions(vec!["part".to_string()])
            .build(),
    )
    .await?;
    let t1 = crate::lakesoul_table::LakeSoulTable::for_name(&t1_name).await?;
    t1.execute_upsert(batch(
        t1_schema(),
        vec![0, 0, 0, 1, 1, 1, 2, 2, 2],
        vec![1, 2, 3, 11, 12, 13, 21, 22, 23],
    ))
    .await?;

    create_distributed_table(
        client.clone(),
        &t2_name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(t2_schema())
            .with_range_partitions(vec!["part".to_string()])
            .build(),
    )
    .await?;
    let t2 = crate::lakesoul_table::LakeSoulTable::for_name(&t2_name).await?;
    t2.execute_upsert(batch(
        t2_schema(),
        vec![0, 0, 0, 1, 1, 1, 2, 2, 2],
        vec![2, 2, 2, 13, 13, 13, 23, 23, 23],
    ))
    .await?;
    Ok((t1_name, t2_name))
}

/// `id, v` primary-key schema for merge-on-read tests.
pub(crate) fn pk_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("v", DataType::Int32, false),
    ]))
}

/// Writes rows through the normal upsert path, producing one file per call.
pub(crate) async fn upsert_pk(
    table: &str,
    ids: Vec<i32>,
    values: Vec<i32>,
) -> Result<()> {
    let batch = RecordBatch::try_new(
        pk_schema(),
        vec![
            Arc::new(Int32Array::from(ids)) as ArrayRef,
            Arc::new(Int32Array::from(values)) as ArrayRef,
        ],
    )
    .unwrap();
    crate::lakesoul_table::LakeSoulTable::for_name(table)
        .await?
        .execute_upsert(batch)
        .await
}

#[test]
fn test_merge_on_read_matches_single_node() {
    run_distributed_test(test_merge_on_read_matches_single_node_inner());
}

/// Creates the two merge-on-read test tables used by the distributed tests:
/// one single-work-unit table (`id` primary key, no range partitions) and one
/// three-work-unit table (one range partition per `range` value, bucketed by
/// the `hash` primary key; a range column is part of the merge key, not of the
/// bucket key, so it is not a primary key column). Each upsert produces one
/// file, so both tables have several versions of the same keys across files.
async fn seed_pk_tables(client: MetaDataClientRef) -> Result<(String, String)> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);

    // One work unit: `id` is the primary key and therefore the bucket key.
    let single_unit = format!("distributed_pk_one_{suffix}");
    create_distributed_table(
        client.clone(),
        &single_unit,
        LakeSoulIOConfigBuilder::new()
            .with_schema(pk_schema())
            .with_primary_keys(vec!["id".to_string()])
            .build(),
    )
    .await?;
    upsert_pk(&single_unit, vec![1, 2, 3], vec![10, 20, 30]).await?;
    upsert_pk(&single_unit, vec![2, 3, 4], vec![200, 300, 400]).await?;

    // Three work units: one range partition per `range` value, bucketed by the
    // `hash` primary key. A range column is part of the merge key, not of the
    // bucket key, so it is not a primary key column.
    let multi_unit = format!("distributed_pk_many_{suffix}");
    let schema = Arc::new(Schema::new(vec![
        Field::new("range", DataType::Int32, false),
        Field::new("hash", DataType::Int32, false),
        Field::new("v", DataType::Int32, false),
    ]));
    create_distributed_table(
        client.clone(),
        &multi_unit,
        LakeSoulIOConfigBuilder::new()
            .with_schema(Arc::clone(&schema))
            .with_primary_keys(vec!["hash".to_string()])
            .with_range_partitions(vec!["range".to_string()])
            .build(),
    )
    .await?;
    let table = crate::lakesoul_table::LakeSoulTable::for_name(&multi_unit).await?;
    for (ranges, hashes, values) in [
        (
            vec![0, 0, 1, 1, 2],
            vec![0, 1, 0, 1, 0],
            vec![1, 2, 3, 4, 5],
        ),
        (vec![0, 1], vec![1, 0], vec![22, 33]),
    ] {
        table
            .execute_upsert(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int32Array::from(ranges)) as ArrayRef,
                        Arc::new(Int32Array::from(hashes)) as ArrayRef,
                        Arc::new(Int32Array::from(values)) as ArrayRef,
                    ],
                )
                .unwrap(),
            )
            .await?;
    }
    Ok((single_unit, multi_unit))
}

async fn test_merge_on_read_matches_single_node_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (single_unit, multi_unit) = seed_pk_tables(client.clone()).await?;

    let (worker_urls, mut workers) = spawn_workers(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;
    let single_node = single_node_factory(client.clone())?;

    #[rustfmt::skip]
    let queries: Vec<(String, Vec<&str>)> = vec![
        // Single work unit: merging, not concatenating, is what makes these
        // numbers right.
        (
            format!("SELECT count(*) AS cnt FROM {single_unit}"),
            vec![
                "+-----+",
                "| cnt |",
                "+-----+",
                "| 4   |",
                "+-----+"
            ],
        ),
        (
            format!("SELECT sum(v) AS total FROM {single_unit}"),
            vec![
                "+-------+",
                "| total |",
                "+-------+",
                "| 910   |",
                "+-------+",
            ],
        ),
        (
            format!("SELECT id, v FROM {single_unit} ORDER BY id"),
            vec![
                "+----+-----+",
                "| id | v   |",
                "+----+-----+",
                "| 1  | 10  |",
                "| 2  | 200 |",
                "| 3  | 300 |",
                "| 4  | 400 |",
                "+----+-----+",
            ],
        ),
        // A hash `GROUP BY` forces a repartition after the scan: if a merge
        // work unit were executed once per consumer task, these counts would
        // multiply.
        (
            format!(
                "SELECT id, count(*) AS c FROM {single_unit} GROUP BY id ORDER BY id"
            ),
            vec![
                "+----+---+",
                "| id | c |",
                "+----+---+",
                "| 1  | 1 |",
                "| 2  | 1 |",
                "| 3  | 1 |",
                "| 4  | 1 |",
                "+----+---+",
            ],
        ),
        // Several work units behind a distributed union.
        (
            format!("SELECT count(*) AS cnt FROM {multi_unit}"),
            vec!["+-----+", "| cnt |", "+-----+", "| 5   |", "+-----+"],
        ),
        (
            format!("SELECT sum(v) AS total FROM {multi_unit}"),
            vec![
                "+-------+",
                "| total |",
                "+-------+",
                "| 65    |",
                "+-------+",
            ],
        ),
        (
            format!("SELECT range, hash, v FROM {multi_unit} ORDER BY range, hash"),
            vec![
                "+-------+------+----+",
                "| range | hash | v  |",
                "+-------+------+----+",
                "| 0     | 0    | 1  |",
                "| 0     | 1    | 22 |",
                "| 1     | 0    | 33 |",
                "| 1     | 1    | 4  |",
                "| 2     | 0    | 5  |",
                "+-------+------+----+",
            ],
        ),
        (
            format!(
                "SELECT hash, count(*) AS c FROM {multi_unit} GROUP BY hash ORDER BY hash"
            ),
            vec![
                "+------+---+",
                "| hash | c |",
                "+------+---+",
                "| 0    | 3 |",
                "| 1    | 2 |",
                "+------+---+",
            ],
        ),
    ];
    assert_matches_single_node(&distributed, &single_node, &queries).await?;

    // "Exactly once" is asserted through the results above: every query is
    // compared against the single-node session, so a work unit executed twice
    // would multiply the counts and sums, and one split across tasks would
    // corrupt the merge instead of returning the version that wins.
    workers.abort_all();
    Ok(())
}

/// Regression test for merge work-unit atomicity when workers outnumber the
/// merge work units.
///
/// With 5 workers for 3 range partitions, the distributed planner has more
/// stage tasks than merge work units. The children-isolator union then
/// allocates several tasks to one `MergeParquetExec` (it inherits
/// `Desired(N)` from its file scans) and scales the leaves up by slicing each
/// version file into byte ranges — so the same primary key's versions merge in
/// different tasks and the scan returns stale or duplicate rows. Every merge
/// work unit must stay pinned to one task instead, in both plan shapes: the
/// union case and the single-work-unit scan without a union.
#[test]
fn test_merge_work_units_pinned_to_one_task() {
    run_distributed_test(test_merge_work_units_pinned_to_one_task_inner());
}

async fn test_merge_work_units_pinned_to_one_task_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (single_unit, multi_unit) = seed_pk_tables(client.clone()).await?;

    // 5 workers for 3 merge work units: more stage tasks than work units, so
    // the planner has surplus slots it must not spend on splitting a merge.
    let (worker_urls, mut workers) = spawn_workers(5).await;
    let distributed = LakeSoulSessionFactory::new(client.clone(), &CoreArgs::default())?
        .with_distributed(DistributedOptions {
            discovery: WorkerDiscovery::Static(worker_urls),
            fallback_to_local: false,
            target_partitions: 5,
            bytes_per_partition: Some(1),
            max_tasks_per_stage: 0,
            max_tasks_per_query: 0,
            locality: None,
        });
    let single_node = single_node_factory(client.clone())?;

    // The same result-equality assertions as `test_merge_on_read_matches_single_node`:
    // distributed results must equal the single-node session for both plan
    // shapes. `assert_matches_single_node` only compares results; the pinning
    // of merge work units to one task is checked by the explicit `EXPLAIN
    // ANALYZE` loop below.
    let queries: Vec<(String, Vec<&str>)> = vec![
        // Single work unit without a scan union.
        (
            format!("SELECT count(*) AS cnt FROM {single_unit}"),
            vec!["+-----+", "| cnt |", "+-----+", "| 4   |", "+-----+"],
        ),
        (
            format!(
                "SELECT id, count(*) AS c FROM {single_unit} GROUP BY id ORDER BY id"
            ),
            vec![
                "+----+---+",
                "| id | c |",
                "+----+---+",
                "| 1  | 1 |",
                "| 2  | 1 |",
                "| 3  | 1 |",
                "| 4  | 1 |",
                "+----+---+",
            ],
        ),
        // Several work units behind a distributed union.
        (
            format!("SELECT count(*) AS cnt FROM {multi_unit}"),
            vec!["+-----+", "| cnt |", "+-----+", "| 5   |", "+-----+"],
        ),
        (
            format!("SELECT sum(v) AS total FROM {multi_unit}"),
            vec![
                "+-------+",
                "| total |",
                "+-------+",
                "| 65    |",
                "+-------+",
            ],
        ),
        (
            format!(
                "SELECT hash, count(*) AS c FROM {multi_unit} GROUP BY hash ORDER BY hash"
            ),
            vec![
                "+------+---+",
                "| hash | c |",
                "+------+---+",
                "| 0    | 3 |",
                "| 1    | 2 |",
                "+------+---+",
            ],
        ),
    ];
    assert_matches_single_node(&distributed, &single_node, &queries).await?;

    // And the plan must pin every merge work unit to one task in both shapes.
    let dist_ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    for (sql, _) in &queries {
        let explain_sql = format!("EXPLAIN ANALYZE {sql}");
        let plan = dist_ctx.sql(&explain_sql).await?.collect().await?;
        let explain = datafusion::arrow::util::pretty::pretty_format_batches(&plan)
            .unwrap()
            .to_string();
        assert_merge_work_units_pinned(&explain, sql);
    }

    workers.abort_all();
    Ok(())
}

/// CDC tombstones and pushdown over a merge-on-read table: a delete of a key
/// written in an earlier file, an update, and a key only the latest file has,
/// read through filters, projections and a limited ordering.
#[test]
fn test_cdc_deletes_and_pushdown_match_single_node() {
    run_distributed_test(test_cdc_deletes_and_pushdown_match_single_node_inner());
}

async fn test_cdc_deletes_and_pushdown_match_single_node_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let table = format!("distributed_cdc_{suffix}");
    create_cdc_table(client.clone(), &table, PhysicalFormat::Parquet).await?;
    let lakehouse = crate::lakesoul_table::LakeSoulTable::for_name(&table).await?;
    for batch in [
        cdc_batch(&[1, 2, 3], &[10, 20, 30], &["insert", "insert", "insert"]),
        cdc_batch(&[2], &[200], &["insert"]),
        cdc_batch(&[1], &[10], &["delete"]),
        cdc_batch(&[4], &[40], &["insert"]),
    ] {
        lakehouse.execute_upsert(batch).await?;
    }

    let (worker_urls, mut workers) = spawn_workers(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;
    let single_node = single_node_factory(client.clone())?;

    let queries: Vec<(String, Vec<&str>)> = vec![
        (
            format!("SELECT count(*) AS cnt FROM {table}"),
            vec!["+-----+", "| cnt |", "+-----+", "| 3   |", "+-----+"],
        ),
        (
            format!("SELECT id, score FROM {table} ORDER BY id"),
            vec![
                "+----+-------+",
                "| id | score |",
                "+----+-------+",
                "| 2  | 200   |",
                "| 3  | 30    |",
                "| 4  | 40    |",
                "+----+-------+",
            ],
        ),
        (
            format!("SELECT sum(score) AS total FROM {table}"),
            vec![
                "+-------+",
                "| total |",
                "+-------+",
                "| 270   |",
                "+-------+",
            ],
        ),
        (
            format!("SELECT id FROM {table} WHERE id > 2 ORDER BY id"),
            vec!["+----+", "| id |", "+----+", "| 3  |", "| 4  |", "+----+"],
        ),
        (
            format!("SELECT score FROM {table} ORDER BY score DESC LIMIT 2"),
            vec![
                "+-------+",
                "| score |",
                "+-------+",
                "| 200   |",
                "| 40    |",
                "+-------+",
            ],
        ),
    ];
    assert_matches_single_node(&distributed, &single_node, &queries).await?;
    workers.abort_all();
    Ok(())
}

/// Queries running while writes commit must always see a consistent snapshot:
/// because every merge work unit runs exactly once and whole, a primary key
/// can never appear twice and no version can be lost. Keys are written as
/// `id -> 10 * id`, so a consistent snapshot is fully determined by its row
/// count and sum.
#[test]
fn test_queries_during_concurrent_upserts_stay_consistent() {
    run_distributed_test(test_queries_during_concurrent_upserts_stay_consistent_inner());
}

async fn test_queries_during_concurrent_upserts_stay_consistent_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let table = format!("distributed_concurrent_{suffix}");
    create_distributed_table(
        client.clone(),
        &table,
        LakeSoulIOConfigBuilder::new()
            .with_schema(pk_schema())
            .with_primary_keys(vec!["id".to_string()])
            .build(),
    )
    .await?;
    upsert_pk(&table, vec![1, 2, 3], vec![10, 20, 30]).await?;

    let (worker_urls, mut workers) = spawn_workers(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    let sql = format!(
        "SELECT count(*) AS c, count(DISTINCT id) AS d, sum(v) AS s FROM {table}"
    );

    let mut samples = 0usize;
    let mut last_count: Option<i64> = None;
    // Returns the sampled (count, distinct, sum) triple.
    let check = |batches: &[RecordBatch],
                 samples: &mut usize,
                 last_count: &mut Option<i64>|
     -> (i64, i64, i64) {
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(*) is Int64")
            .value(0);
        let distinct = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(DISTINCT) is Int64")
            .value(0);
        let sum = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum is Int64")
            .value(0);
        assert_eq!(count, distinct, "a primary key appeared twice");
        // The seeded keys are 1..=3 (v = 10 * id) and the writer commits
        // 10, 11, ... one at a time, so a consistent snapshot is the seed plus
        // a prefix of the write sequence: the sum pins down exactly which
        // prefix was read, catching both lost and stale versions.
        let written = count - 3;
        let expected: i64 = 60 + (10..10 + written).map(|id| id * 10).sum::<i64>();
        assert_eq!(
            sum, expected,
            "snapshot is not a consistent prefix (count={count})"
        );
        // Visibility must never move backwards while writes commit.
        if let Some(previous) = *last_count {
            assert!(
                count >= previous,
                "sampled count moved backwards: {previous} -> {count}"
            );
        }
        *last_count = Some(count);
        *samples += 1;
        (count, distinct, sum)
    };

    // One sample before the writer starts, so a fast writer cannot make the
    // loop body vacuous.
    check(
        &ctx.sql(&sql).await?.collect().await?,
        &mut samples,
        &mut last_count,
    );

    let writer = tokio::spawn(async move {
        for key in 10..40 {
            upsert_pk(&table, vec![key], vec![key * 10]).await.unwrap();
        }
    });
    while !writer.is_finished() {
        check(
            &ctx.sql(&sql).await?.collect().await?,
            &mut samples,
            &mut last_count,
        );
        tokio::task::yield_now().await;
    }
    writer.await.expect("writer task");

    // The final state must observe every committed write, not a stale
    // snapshot of the initial one: the 3 seed rows plus all 30 written keys.
    let (count, distinct, sum) = check(
        &ctx.sql(&sql).await?.collect().await?,
        &mut samples,
        &mut last_count,
    );
    assert_eq!(count, 33, "final query must see every committed write");
    assert_eq!(distinct, 33);
    let expected: i64 = 60 + (10..40).map(|id| i64::from(id * 10)).sum::<i64>();
    assert_eq!(sum, expected, "final query must see every committed write");
    workers.abort_all();
    Ok(())
}

/// Runs every SQL query on the distributed and the single-node session and
/// asserts identical (sorted) results.
async fn assert_matches_single_node(
    distributed: &LakeSoulSessionFactory,
    single_node: &LakeSoulSessionFactory,
    queries: &[(String, Vec<&str>)],
) -> Result<()> {
    let dist_ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    let local_ctx = single_node.create_session(&LakeSoulSessionOptions::default())?;
    for (sql, expected) in queries {
        let dist_result = dist_ctx.sql(sql).await?.collect().await?;
        let local_result = local_ctx.sql(sql).await?.collect().await?;
        assert_batches_eq(&format!("{sql} (distributed)"), expected, &dist_result);
        assert_batches_eq(&format!("{sql} (single-node)"), expected, &local_result);
    }
    Ok(())
}

/// Like [`assert_matches_single_node`], but compares the results in their
/// original output order instead of sorting the rows first: an `ORDER BY`
/// that is a total order must produce exactly the expected sequence, which a
/// sorted comparison cannot observe.
async fn assert_matches_single_node_ordered(
    distributed: &LakeSoulSessionFactory,
    single_node: &LakeSoulSessionFactory,
    queries: &[(String, Vec<&str>)],
) -> Result<()> {
    let dist_ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    let local_ctx = single_node.create_session(&LakeSoulSessionOptions::default())?;
    for (sql, expected) in queries {
        let dist_result = dist_ctx.sql(sql).await?.collect().await?;
        let local_result = local_ctx.sql(sql).await?.collect().await?;
        assert_batches_eq_ordered(
            &format!("{sql} (distributed)"),
            expected,
            &dist_result,
        );
        assert_batches_eq_ordered(
            &format!("{sql} (single-node)"),
            expected,
            &local_result,
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Distributed-execution proof helpers
// ---------------------------------------------------------------------------

/// How long a query may take from `sql()` through planning to the end of
/// execution before a fault or cancellation test gives up.
const EXECUTION_TIMEOUT: Duration = Duration::from_secs(60);

/// Runs `sql` end to end — `ctx.sql` (planning), scheduling and `collect`
/// (execution) — under one timeout, so a query that hangs anywhere surfaces
/// as the timeout instead of the test hanging because only `collect` was
/// wrapped.
async fn collect_within_timeout(
    ctx: &SessionContext,
    sql: &str,
    limit: Duration,
) -> Result<Vec<RecordBatch>> {
    let ctx = ctx.clone();
    let sql = sql.to_string();
    let fut = async move { ctx.sql(&sql).await?.collect().await };
    let batches = tokio::time::timeout(limit, fut).await.map_err(|_| {
        DataFusionError::Execution(format!("query did not finish within {limit:?}"))
    })??;
    Ok(batches)
}

/// Runs `sql` end to end under [`EXECUTION_TIMEOUT`] and asserts that it
/// fails: the timeout itself is a hang and panics (a failure test must pin
/// that the query *fails* in bounded time, not merely that something
/// eventually errored), and a success means the injected failure was masked.
///
/// Whether the error is the injected one is proven by the caller's counters
/// (the worker recorded being asked), not by error text.
async fn expect_query_failure_within(ctx: &SessionContext, sql: &str) -> Result<()> {
    let ctx = ctx.clone();
    let fut = {
        let sql = sql.to_string();
        async move { ctx.sql(&sql).await?.collect().await }
    };
    match tokio::time::timeout(EXECUTION_TIMEOUT, fut).await {
        Err(_) => {
            panic!("query hung instead of failing within {EXECUTION_TIMEOUT:?}: {sql}")
        }
        Ok(Ok(batches)) => {
            panic!("the query must fail, not succeed with: {batches:?}")
        }
        Ok(Err(_)) => Ok(()),
    }
}

/// A worker session builder that counts every task handed to its worker and
/// then builds a normal one, so a test can prove a query really reached a
/// worker instead of running on the coordinator.
///
/// Reduced parity, deliberate: it registers the full LakeSoul codec list
/// (position-addressed, so a worker must resolve every position the
/// coordinator can stamp) but omits the production worker's vector-search
/// UDFs and identity-header handling. That is exactly what the parquet-only
/// tests using it need; a test that needs production parity builds its worker
/// through `crate::distributed::lakesoul_worker` instead.
struct CountingSessionBuilder {
    received: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl datafusion_distributed::WorkerSessionBuilder for CountingSessionBuilder {
    async fn build_session_state(
        &self,
        ctx: datafusion_distributed::WorkerQueryContext,
    ) -> datafusion::common::Result<datafusion::execution::SessionState> {
        self.received.fetch_add(1, Ordering::SeqCst);
        let mut builder = ctx.builder;
        // Same codecs, in the same order, as the coordinator session: a plan
        // payload names the position of the codec that wrote it, so the
        // worker must resolve every position the coordinator can stamp.
        for codec in crate::distributed::codec::user_codecs() {
            builder = builder.with_distributed_user_codec_arc(codec);
        }
        Ok(builder.build())
    }
}

/// Counts a task when it arrives, then pauses before building the worker
/// session.  A test can partition the coordinator-worker link while the task
/// is provably in flight on the worker.
struct SlowCountingSessionBuilder {
    received: Arc<AtomicUsize>,
    delay: Duration,
}

#[async_trait::async_trait]
impl datafusion_distributed::WorkerSessionBuilder for SlowCountingSessionBuilder {
    async fn build_session_state(
        &self,
        ctx: datafusion_distributed::WorkerQueryContext,
    ) -> datafusion::common::Result<datafusion::execution::SessionState> {
        self.received.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        let mut builder = ctx.builder;
        for codec in crate::distributed::codec::user_codecs() {
            builder = builder.with_distributed_user_codec_arc(codec);
        }
        Ok(builder.build())
    }
}

/// Like [`spawn_workers_with_task_recording`], but each worker holds every
/// task for `delay` after recording it.
async fn spawn_slow_workers_with_task_recording(
    workers: usize,
    delay: Duration,
) -> (Vec<String>, Vec<Arc<AtomicUsize>>, JoinSet<()>) {
    let mut urls = Vec::new();
    let mut receipts = Vec::new();
    let mut join_set = JoinSet::new();
    for _ in 0..workers {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        urls.push(format!(
            "http://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        ));
        let received = Arc::new(AtomicUsize::new(0));
        let worker = Worker::from_session_builder(SlowCountingSessionBuilder {
            received: Arc::clone(&received),
            delay,
        })
        .with_runtime_env(
            crate::session::build_worker_runtime_env(
                &CoreArgs::default(),
                ExecutionMemoryArgs::default().create_pool(),
            )
            .unwrap(),
        )
        .with_version(crate::distributed::DISTRIBUTED_PROTOCOL_VERSION);
        join_set.spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(worker.into_worker_server())
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        receipts.push(received);
    }
    (urls, receipts, join_set)
}

/// Like `spawn_workers`, but every worker counts the tasks it is handed, so a
/// test can prove the workers actually received them.
async fn spawn_workers_with_task_recording(
    workers: usize,
) -> (Vec<String>, Vec<Arc<AtomicUsize>>, JoinSet<()>) {
    let mut urls = Vec::new();
    let mut receipts = Vec::new();
    let mut join_set = JoinSet::new();
    for _ in 0..workers {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        urls.push(format!(
            "http://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        ));
        let received = Arc::new(AtomicUsize::new(0));
        let worker = Worker::from_session_builder(CountingSessionBuilder {
            received: Arc::clone(&received),
        })
        .with_runtime_env(
            crate::session::build_worker_runtime_env(
                &CoreArgs::default(),
                ExecutionMemoryArgs::default().create_pool(),
            )
            .unwrap(),
        )
        .with_version(crate::distributed::DISTRIBUTED_PROTOCOL_VERSION);
        join_set.spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(worker.into_worker_server())
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        receipts.push(received);
    }
    (urls, receipts, join_set)
}

/// Total tasks the recording workers have been handed so far.
fn recorded_tasks(receipts: &[Arc<AtomicUsize>]) -> usize {
    receipts.iter().map(|c| c.load(Ordering::SeqCst)).sum()
}

/// A TCP proxy in front of a worker, so a test can cut and restore the
/// coordinator-to-worker network without stopping the worker process itself.
#[derive(Clone)]
struct PartitionProxy {
    shutdown: tokio::sync::watch::Sender<bool>,
}

impl PartitionProxy {
    /// Drop every live connection and stop accepting new ones.
    fn partition(&self) {
        let _ = self.shutdown.send(true);
    }

    /// Accept connections again.
    fn heal(&self) {
        let _ = self.shutdown.send(false);
    }
}

/// Put a [`PartitionProxy`] in front of each worker URL.
async fn spawn_partition_proxies(
    worker_urls: Vec<String>,
) -> (Vec<String>, Vec<PartitionProxy>, JoinSet<()>) {
    let mut proxy_urls = Vec::with_capacity(worker_urls.len());
    let mut proxies = Vec::with_capacity(worker_urls.len());
    let mut tasks = JoinSet::new();
    for worker_url in worker_urls {
        let target = worker_url
            .strip_prefix("http://")
            .unwrap_or(&worker_url)
            .to_string();
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown, receiver) = tokio::sync::watch::channel(false);
        tasks.spawn(async move {
            run_partition_proxy(listener, target, receiver).await;
        });
        proxy_urls.push(format!("http://{addr}"));
        proxies.push(PartitionProxy { shutdown });
    }
    (proxy_urls, proxies, tasks)
}

async fn run_partition_proxy(
    listener: tokio::net::TcpListener,
    target: String,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let mut connections = JoinSet::new();
    loop {
        if *shutdown.borrow() {
            connections.abort_all();
            while connections.join_next().await.is_some() {}
            if shutdown.changed().await.is_err() {
                return;
            }
            continue;
        }
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((mut client, _)) = accepted else { continue };
                let target = target.clone();
                let mut shutdown = shutdown.clone();
                connections.spawn(async move {
                    let Ok(mut upstream) =
                        tokio::net::TcpStream::connect(&target).await
                    else {
                        return;
                    };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut upstream) => {}
                        _ = shutdown.changed() => {}
                    }
                });
            }
            _ = shutdown.changed() => {}
        }
        while connections.try_join_next().is_some() {}
    }
}

/// A store that pauses each worker's *first* file read at a gate: the read
/// resumes when the watched channel turns `true`, so a test can commit a new
/// version while the workers hold dispatched, blocked tasks.
#[derive(Debug)]
struct GatedStore {
    table_gates: BTreeMap<String, TableReadGate>,
    inner: Arc<dyn object_store::ObjectStore>,
    gate: tokio::sync::watch::Receiver<bool>,
    /// Whether every read waits at the gate instead of only the first read
    /// per worker instance.
    block_all_reads: bool,
    /// Whether this worker instance already reached the gate.
    reached: std::sync::atomic::AtomicBool,
    /// Reads that have parked at the gate, incremented when a gated read
    /// arrives (the waiting happens after this counter is bumped, so a test
    /// that waits for `arrived > 0` knows the read is blocked mid-flight,
    /// not merely dispatched).
    arrived: Arc<AtomicUsize>,
}

impl std::fmt::Display for GatedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "gated-store")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for GatedStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        // Separate gates let admission tests identify which query is running.
        // Use a whole path component so table_1 cannot match table_10.
        let table_gate = location
            .as_ref()
            .split('/')
            .find_map(|part| self.table_gates.get(part));
        // The receiver is cloned because `borrow_and_update`/`changed` need
        // `&mut`; a fresh clone returns the current value from
        // `borrow_and_update`, so an already-open gate never blocks.
        if self.block_all_reads || !self.reached.swap(true, Ordering::SeqCst) {
            self.arrived.fetch_add(1, Ordering::SeqCst);
            let mut gate = match table_gate {
                Some((gate, reads)) => {
                    reads.fetch_add(1, Ordering::SeqCst);
                    gate.clone()
                }
                None => self.gate.clone(),
            };
            while !*gate.borrow_and_update() {
                gate.changed()
                    .await
                    .map_err(|_| object_store::Error::Generic {
                        store: "gated-store",
                        source: "the gate was dropped before it opened".into(),
                    })?;
            }
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Like `spawn_workers_with_task_recording`, but each worker's object store
/// pauses its first file read at `gate` (opened when the channel sends
/// `true`), so a test can commit a version while the workers hold dispatched,
/// blocked tasks.
/// Like [`spawn_observable_workers`], but each worker's object store is a
/// [`GatedStore`] sharing `gate`, and instead of session-builder receipts the
/// function returns each worker's gate-arrival counter: a test can wait until
/// every worker's first read is parked at the (still closed) gate and know
/// the workers are blocked mid-read, not merely handed a task.
pub(crate) async fn spawn_gated_workers(
    workers: usize,
    gate: tokio::sync::watch::Receiver<bool>,
) -> (Vec<String>, Vec<Arc<AtomicUsize>>, Vec<Worker>, JoinSet<()>) {
    spawn_gated_workers_with_admission(workers, gate, WorkerAdmissionConfig::default())
        .await
}

/// Like [`spawn_gated_workers`], with an explicit worker admission budget.
pub(crate) async fn spawn_gated_workers_with_admission(
    workers: usize,
    gate: tokio::sync::watch::Receiver<bool>,
    admission: WorkerAdmissionConfig,
) -> (Vec<String>, Vec<Arc<AtomicUsize>>, Vec<Worker>, JoinSet<()>) {
    spawn_gated_workers_inner(workers, gate, admission, false, BTreeMap::new()).await
}

/// Like [`spawn_gated_workers_with_admission`], but every file read parks at
/// the gate until it opens, instead of only the first read per worker.
pub(crate) async fn spawn_all_reads_gated_workers_with_admission(
    workers: usize,
    gate: tokio::sync::watch::Receiver<bool>,
    admission: WorkerAdmissionConfig,
) -> (Vec<String>, Vec<Arc<AtomicUsize>>, Vec<Worker>, JoinSet<()>) {
    spawn_gated_workers_inner(workers, gate, admission, true, BTreeMap::new()).await
}

pub(crate) type TableReadGate = (tokio::sync::watch::Receiver<bool>, Arc<AtomicUsize>);

pub(crate) async fn spawn_gated_workers_inner(
    workers: usize,
    gate: tokio::sync::watch::Receiver<bool>,
    admission: WorkerAdmissionConfig,
    block_all_reads: bool,
    table_gates: BTreeMap<String, TableReadGate>,
) -> (Vec<String>, Vec<Arc<AtomicUsize>>, Vec<Worker>, JoinSet<()>) {
    let mut urls = Vec::new();
    let mut arrived = Vec::new();
    let mut handles = Vec::new();
    let mut join_set = JoinSet::new();
    for _ in 0..workers {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        urls.push(format!(
            "http://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        ));
        let arrived_at_gate = Arc::new(AtomicUsize::new(0));
        let runtime = crate::session::build_worker_runtime_env(
            &CoreArgs::default(),
            ExecutionMemoryArgs::default().create_pool(),
        )
        .unwrap();
        runtime.register_object_store(
            &url::Url::parse("file://").unwrap(),
            Arc::new(GatedStore {
                table_gates: table_gates.clone(),
                inner: Arc::new(object_store::local::LocalFileSystem::new()),
                gate: gate.clone(),
                block_all_reads,
                reached: std::sync::atomic::AtomicBool::new(false),
                arrived: Arc::clone(&arrived_at_gate),
            }),
        );
        let options = LakeSoulWorkerOptions {
            core_args: CoreArgs::default(),
            memory_pool: ExecutionMemoryArgs::default().create_pool(),
            memory_monitor: None,
            admission: admission.clone(),
            status_heartbeat_interval: std::time::Duration::from_secs(1),
        };
        let worker = crate::distributed::lakesoul_worker(&options)
            .unwrap()
            .with_runtime_env(runtime)
            .with_version(crate::distributed::DISTRIBUTED_PROTOCOL_VERSION);
        handles.push(worker.clone());
        let observability = worker.with_observability_service(Arc::new(
            StaticWorkerResolver::new(Vec::new()).unwrap(),
        ));
        join_set.spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(worker.into_worker_server())
                .add_service(observability)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        arrived.push(arrived_at_gate);
    }
    (urls, arrived, handles, join_set)
}

/// Runs `sql` on the distributed session and asserts that at least
/// `min_workers` distinct recording workers were handed tasks of it, so a
/// test proves the query's work really spread over the workers instead of
/// reading that off a plan. Returns the batches in stream order.
async fn collect_on_workers(
    distributed: &LakeSoulSessionFactory,
    receipts: &[Arc<AtomicUsize>],
    sql: &str,
    min_workers: usize,
) -> Result<Vec<RecordBatch>> {
    let before: Vec<usize> = receipts
        .iter()
        .map(|received| received.load(Ordering::SeqCst))
        .collect();
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    let batches = collect_within_timeout(&ctx, sql, EXECUTION_TIMEOUT).await?;
    let per_worker: Vec<usize> = receipts
        .iter()
        .zip(&before)
        .map(|(received, before)| received.load(Ordering::SeqCst) - before)
        .collect();
    let active = per_worker.iter().filter(|count| **count > 0).count();
    assert!(
        active >= min_workers,
        "{sql}: {active} worker(s) ran its tasks while it executed, fewer \
         than the {min_workers} expected; per-worker task counts: {per_worker:?}"
    );
    Ok(batches)
}

/// Runs one SQL query on the distributed session and asserts in one place
/// that it really executed on the workers:
///
/// 1. the physical plan has distributed stages (`DistributedExec`), not the
///    coordinator-only plan a distributed session produces for shapes it
///    does not distribute;
/// 2. while the query ran, at least one recording worker was handed a task;
/// 3. the result equals `expected` — in output order when `ordered`, as a
///    row multiset otherwise (the shared `assert_batches_eq` sorts rows
///    first, which cannot catch an `ORDER BY` error).
async fn assert_query_runs_on_workers(
    distributed: &LakeSoulSessionFactory,
    receipts: &[Arc<AtomicUsize>],
    sql: &str,
    expected: &[&str],
    ordered: bool,
) -> Result<()> {
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let explain = display_plan_ascii(plan.as_ref(), false);
    assert!(
        plan.is::<DistributedExec>(),
        "the plan must have distributed stages:\n{explain}"
    );
    let batches = collect_on_workers(distributed, receipts, sql, 1).await?;
    if ordered {
        assert_batches_eq_ordered(sql, expected, &batches);
    } else {
        assert_batches_eq(sql, expected, &batches);
    }
    Ok(())
}

/// Polls until every counter is at least one — every worker's first read is
/// parked at its gate — or panics at the deadline.
///
/// Waiting on the gate's own arrival counter (not a session-builder or
/// dispatch count) is what makes a test's "the workers hold blocked tasks"
/// claim real: a dispatched task that never started reading would not block.
pub(crate) async fn wait_until_all_reached(counters: &[Arc<AtomicUsize>], label: &str) {
    for _ in 0..600 {
        if counters.iter().all(|c| c.load(Ordering::SeqCst) > 0) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let reached: Vec<usize> = counters.iter().map(|c| c.load(Ordering::SeqCst)).collect();
    panic!("not every {label} parked a read at the gate within 30 s: {reached:?}");
}

async fn initialized_tasks(
    observer: &mut ObservabilityServiceClient<tonic::transport::Channel>,
) -> Result<usize> {
    Ok(observer
        .get_task_progress(GetTaskProgressRequest {})
        .await?
        .into_inner()
        .tasks
        .len())
}

/// Waits for initialized plans, not empty cache entries, to drain. The
/// deadline includes the observation RPCs, and RPC errors fail the test.
async fn wait_until_no_initialized_tasks(
    observer: &mut ObservabilityServiceClient<tonic::transport::Channel>,
    label: &str,
) -> Result<()> {
    let mut remaining = 0;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            remaining = initialized_tasks(observer).await?;
            if remaining == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| {
        DataFusionError::Execution(format!(
            "{label} must release its initialized plans within 5 s; \
             {remaining} task(s) still hold a plan"
        ))
    })?
}

/// Connects to the observability service of every worker in `urls`.
async fn connect_observers(
    urls: &[String],
) -> Result<Vec<ObservabilityServiceClient<tonic::transport::Channel>>> {
    let mut observers = Vec::with_capacity(urls.len());
    for url in urls {
        observers.push(ObservabilityServiceClient::connect(url.clone()).await?);
    }
    Ok(observers)
}

/// Runs a `count(*)` on `ctx` under the execution timeout and asserts it
/// returns `expected`: workers stay usable after a query ends, is cancelled
/// or fails.
async fn assert_count(
    ctx: &SessionContext,
    table: &str,
    expected: i64,
    why: &str,
) -> Result<()> {
    let batches = collect_within_timeout(
        ctx,
        &format!("SELECT count(*) AS c FROM {table}"),
        EXECUTION_TIMEOUT,
    )
    .await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count(*) yields int64")
            .value(0),
        expected,
        "{why}"
    );
    Ok(())
}

/// Asserts every merge — each holds whole (range partition, bucket) work
/// units — stays in a single distributed task.
///
/// A merge split across `tasks=N` sees only a byte slice of every version
/// file, so the same primary key's versions land in different tasks and the
/// merge emits stale or duplicate rows. The task map of the distributed plan
/// (`EXPLAIN ANALYZE`) is the observable surface of that contract:
///
/// - With a `DistributedUnionExec` (several merges), every union task slot
///   must reference a merge child with an inner task count of 1 —
///   multi-task allocations are displayed as `c0(0/2)` markers.
/// - Without a union (one merge), its stage must run in one task, or the
///   plan must execute entirely in the coordinator's head stage.
///
/// The cap is on distributed tasks, not the merge's local output lanes.
///
/// Only merge-on-read (primary-key) tables are covered: append-only tables
/// distribute their scan legitimately.
fn assert_merge_work_units_pinned(explain: &str, sql: &str) {
    if explain
        .lines()
        .any(|line| line.contains("DistributedUnionExec"))
    {
        for line in explain
            .lines()
            .filter(|line| line.contains("DistributedUnionExec"))
        {
            // Only the task map precedes `metrics=[...]`; multi-task
            // allocations are the sole source of parentheses there.
            let task_map = line.split("metrics=").next().unwrap_or(line);
            assert!(
                !task_map.contains('('),
                "merge work unit split across union task slots for {sql}: {task_map}"
            );
        }
    } else {
        let mut current_tasks = None;
        for line in explain.lines() {
            if let Some(rest) = line.split("tasks=").nth(1)
                && let Some(tasks) = rest
                    .split(',')
                    .next()
                    .and_then(|value| value.trim().parse::<usize>().ok())
            {
                current_tasks = Some(tasks);
            }
            if line.contains("MergeParquetExec") || line.contains("LakeSoulScanExec") {
                // `None` means the plan runs entirely in the head stage on
                // the coordinator (one task), which satisfies the contract.
                assert!(
                    current_tasks.is_none_or(|tasks| tasks == 1),
                    "merge work unit split across distributed tasks for {sql}; \
                     every stage containing a merge-on-read scan must run in one task. \
                     EXPLAIN:\n{explain}"
                );
            }
        }
    }
}

const FILTER_RESULT: &[&str] = &[
    "+------+----+",
    "| part | b  |",
    "+------+----+",
    "| 1    | 11 |",
    "| 1    | 12 |",
    "| 1    | 13 |",
    "| 2    | 21 |",
    "| 2    | 22 |",
    "| 2    | 23 |",
    "+------+----+",
];

#[test]
fn test_distributed_scan_filter_aggregate_join() {
    run_distributed_test(test_distributed_scan_filter_aggregate_join_inner());
}

async fn test_distributed_scan_filter_aggregate_join_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (t1, t2) = seed_tables(client.clone()).await?;

    let (worker_urls, mut workers) = spawn_workers(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;
    let single_node = single_node_factory(client.clone())?;

    let queries: Vec<(String, Vec<&str>)> = vec![
        (
            format!("SELECT part, b FROM {t1} WHERE b > 5 ORDER BY part, b"),
            FILTER_RESULT.to_vec(),
        ),
        (
            format!(
                "SELECT part, count(*) AS cnt, sum(b) AS total \
                 FROM {t1} GROUP BY part ORDER BY part"
            ),
            vec![
                "+------+-----+-------+",
                "| part | cnt | total |",
                "+------+-----+-------+",
                "| 0    | 3   | 6     |",
                "| 1    | 3   | 36    |",
                "| 2    | 3   | 66    |",
                "+------+-----+-------+",
            ],
        ),
        (
            format!(
                "SELECT t1.part, t1.b, t2.c FROM {t1} t1 JOIN {t2} t2 \
                 ON t1.part = t2.part AND t1.b = t2.c ORDER BY t1.part, t1.b"
            ),
            vec![
                "+------+----+----+",
                "| part | b  | c  |",
                "+------+----+----+",
                "| 0    | 2  | 2  |",
                "| 0    | 2  | 2  |",
                "| 0    | 2  | 2  |",
                "| 1    | 13 | 13 |",
                "| 1    | 13 | 13 |",
                "| 1    | 13 | 13 |",
                "| 2    | 23 | 23 |",
                "| 2    | 23 | 23 |",
                "| 2    | 23 | 23 |",
                "+------+----+----+",
            ],
        ),
    ];
    assert_matches_single_node(&distributed, &single_node, &queries).await?;

    workers.abort_all();
    Ok(())
}

#[test]
fn test_explain_analyze_shows_distributed_stages() {
    run_distributed_test(test_explain_analyze_shows_distributed_stages_inner());
}

async fn test_explain_analyze_shows_distributed_stages_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (t1, _t2) = seed_tables(client.clone()).await?;

    let (worker_urls, mut workers) = spawn_workers(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;

    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    let sql = format!("EXPLAIN ANALYZE SELECT part, count(*) FROM {t1} GROUP BY part");
    let plan = ctx.sql(&sql).await?.collect().await?;
    let formatted = datafusion::arrow::util::pretty::pretty_format_batches(&plan)
        .unwrap()
        .to_string();

    assert!(
        formatted.contains("DistributedExec"),
        "expected DistributedExec stages in plan:\n{formatted}"
    );
    assert!(
        formatted.contains("NetworkShuffleExec"),
        "expected network shuffles in plan:\n{formatted}"
    );
    assert!(
        formatted.contains("Plan with Metrics"),
        "expected distributed metrics output in plan:\n{formatted}"
    );
    assert!(
        formatted.contains("metrics=[output_rows="),
        "expected node metrics in plan:\n{formatted}"
    );
    assert!(
        formatted.contains("tasks=3"),
        "expected multi-task distributed stage in plan:\n{formatted}"
    );

    workers.abort_all();
    Ok(())
}

/// With static discovery, an empty worker list refuses a query only when the
/// distributed planner cannot plan it at all.
///
/// With no worker listed the distributed planner plans the query single-node
/// by itself — it caps every stage at one task, so no network boundary
/// survives — and that plan is not a failure: it runs on the coordinator in
/// both modes. Kubernetes discovery differs: without an eligible worker its
/// resolver fails the query. `fallback_to_local` only decides what happens
/// when the distributed planner fails, which is pinned by the gate's unit
/// tests.
#[test]
fn test_no_ready_workers_runs_on_the_coordinator() {
    run_distributed_test(test_no_ready_workers_runs_on_the_coordinator_inner());
}

async fn test_no_ready_workers_runs_on_the_coordinator_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (t1, _t2) = seed_tables(client.clone()).await?;

    let sql = format!("SELECT part, b FROM {t1} WHERE b > 5 ORDER BY part, b");
    let queries = vec![(sql.clone(), FILTER_RESULT.to_vec())];
    let single_node = single_node_factory(client.clone())?;

    for fallback_to_local in [false, true] {
        let distributed =
            distributed_factory(client.clone(), Vec::new(), fallback_to_local)?;
        assert_matches_single_node(&distributed, &single_node, &queries).await?;

        // The plan must not pretend to have run on a worker: with no ready
        // worker the query is a single-node plan, not a distributed stage.
        let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
        let plan = ctx
            .sql(&format!("EXPLAIN ANALYZE {sql}"))
            .await?
            .collect()
            .await?;
        let explain = datafusion::arrow::util::pretty::pretty_format_batches(&plan)
            .unwrap()
            .to_string();
        assert!(
            !explain.contains("DistributedExec"),
            "a plan with no ready worker must not claim a distributed stage \
             (fallback_to_local={fallback_to_local}):\n{explain}"
        );
    }
    Ok(())
}

#[test]
fn worker_urls_reject_malformed_entries() {
    use crate::distributed::StaticWorkerResolver;

    let resolver = StaticWorkerResolver::new(vec!["not a url".to_string()]);
    assert!(resolver.is_err());
}

/// An append-only work unit is a plain file scan, so its files fan out over
/// the stage's tasks.
///
/// The table below has no range partition: all nine files of the table form a
/// single work unit. Reading it must still use the workers — the scan leaf is
/// the `DataSourceExec` the merge operator would have wrapped, and the
/// distributed planner splits its one file group by file and byte range —
/// whereas a work unit pinned to a merge operator runs entirely on the
/// coordinator (or in one worker task) however many files it holds.
#[test]
fn test_append_only_scan_fans_out_over_tasks() {
    run_distributed_test(test_append_only_scan_fans_out_over_tasks_inner(None));
}

/// The same fan-out with cache-locality placement on: the placed split and
/// the locality routing must keep every row exactly once and still use
/// several tasks.
#[test]
fn test_append_only_scan_fans_out_with_locality() {
    run_distributed_test(test_append_only_scan_fans_out_over_tasks_inner(Some(
        LocalityOptions::default(),
    )));
}

async fn test_append_only_scan_fans_out_over_tasks_inner(
    locality: Option<LocalityOptions>,
) -> Result<()> {
    const FILES: usize = 9;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_flat_{suffix}");

    create_distributed_table(
        client.clone(),
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(t1_schema())
            .build(),
    )
    .await?;
    let table = crate::lakesoul_table::LakeSoulTable::for_name(&name).await?;
    for round in 0..FILES as i32 {
        table
            .execute_upsert(batch(
                t1_schema(),
                vec![0, 0, 0, 1, 1, 1, 2, 2, 2],
                vec![
                    round * 100 + 1,
                    round * 100 + 2,
                    round * 100 + 3,
                    round * 100 + 11,
                    round * 100 + 12,
                    round * 100 + 13,
                    round * 100 + 21,
                    round * 100 + 22,
                    round * 100 + 23,
                ],
            ))
            .await?;
    }

    // One task per file is reachable: nine workers, and one byte per requested
    // partition, so the desired task count exceeds the number of files.
    let (worker_urls, mut workers) = spawn_workers(FILES).await;
    let distributed = LakeSoulSessionFactory::new(client.clone(), &CoreArgs::default())?
        .with_distributed(DistributedOptions {
            discovery: WorkerDiscovery::Static(worker_urls),
            fallback_to_local: false,
            target_partitions: FILES,
            bytes_per_partition: Some(1),
            max_tasks_per_stage: 0,
            max_tasks_per_query: 0,
            locality,
        });
    let single_node = single_node_factory(client.clone())?;

    // Projections of a partition column only, of a file column, and of both:
    // the scan leaf reads the file columns and takes the partition columns as
    // constants of the work unit.
    let queries: Vec<(String, Vec<&str>)> = vec![
        (
            format!("SELECT count(*) AS cnt FROM {name}"),
            vec!["+-----+", "| cnt |", "+-----+", "| 81  |", "+-----+"],
        ),
        (
            format!(
                "SELECT part, count(*) AS cnt, sum(b) AS total \
                 FROM {name} GROUP BY part ORDER BY part"
            ),
            vec![
                "+------+-----+-------+",
                "| part | cnt | total |",
                "+------+-----+-------+",
                "| 0    | 27  | 10854 |",
                "| 1    | 27  | 11124 |",
                "| 2    | 27  | 11394 |",
                "+------+-----+-------+",
            ],
        ),
        (
            format!("SELECT b FROM {name} WHERE part = 2 AND b < 30 ORDER BY b"),
            vec![
                "+----+", "| b  |", "+----+", "| 21 |", "| 22 |", "| 23 |", "+----+",
            ],
        ),
    ];
    assert_matches_single_node(&distributed, &single_node, &queries).await?;

    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    let sql = format!("EXPLAIN ANALYZE SELECT part, count(*) FROM {name} GROUP BY part");
    let plan = ctx.sql(&sql).await?.collect().await?;
    let explain = datafusion::arrow::util::pretty::pretty_format_batches(&plan)
        .unwrap()
        .to_string();

    assert!(
        !explain.contains("MergeParquetExec"),
        "append-only scan must not need a merge operator:\n{explain}"
    );
    let stage_tasks = explain
        .lines()
        .find(|line| line.contains("Stage 1 ──"))
        .and_then(|line| line.split("tasks=").nth(1))
        .and_then(|rest| rest.split(',').next())
        .and_then(|tasks| tasks.trim().parse::<usize>().ok())
        .unwrap_or_else(|| panic!("no scan stage in plan:\n{explain}"));
    assert!(
        stage_tasks > 1,
        "single-work-unit append-only scan ran in {stage_tasks} task(s); \
         its {FILES} files must fan out over the stage's tasks:\n{explain}"
    );

    workers.abort_all();
    Ok(())
}

/// A split variant spreads the units it owns over the lanes of its scan.
///
/// A task executes every partition of its variant, so the row count must not
/// depend on the spreading: three range-partitioned work units split over two
/// tasks put lanes 0 and 1 of one task into service, and a task that executed
/// lane 0 alone would return only part of its rows.
#[test]
fn test_split_variant_uses_every_lane() {
    run_distributed_test(test_split_variant_uses_every_lane_inner());
}

async fn test_split_variant_uses_every_lane_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (t1, _t2) = seed_tables(client.clone()).await?;
    let (worker_urls, mut workers) = spawn_workers(SPLIT_WORKERS).await;
    let single_node = single_node_factory(client.clone())?;
    // One byte per partition splits every scan over the two workers.
    let distributed = distributed_factory_sized(
        client.clone(),
        worker_urls,
        SPLIT_TARGET_PARTITIONS,
        Some(1),
        false,
    )?;

    let queries = vec![
        (
            format!("SELECT count(*) AS cnt FROM {t1}"),
            vec!["+-----+", "| cnt |", "+-----+", "| 9   |", "+-----+"],
        ),
        (
            format!("SELECT part, sum(b) AS total FROM {t1} GROUP BY part ORDER BY part"),
            vec![
                "+------+-------+",
                "| part | total |",
                "+------+-------+",
                "| 0    | 6     |",
                "| 1    | 36    |",
                "| 2    | 66    |",
                "+------+-------+",
            ],
        ),
    ];
    assert_matches_single_node(&distributed, &single_node, &queries).await?;

    // The case only means something if the scan really was split: a single
    // task executes the whole node and cannot lose a lane.
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    let plan = ctx
        .sql(&format!(
            "EXPLAIN ANALYZE SELECT part, count(*) FROM {t1} GROUP BY part"
        ))
        .await?
        .collect()
        .await?;
    let explain = datafusion::arrow::util::pretty::pretty_format_batches(&plan)
        .unwrap()
        .to_string();
    let stage_tasks = explain
        .lines()
        .find(|line| line.contains("Stage 1 ──"))
        .and_then(|line| line.split("tasks=").nth(1))
        .and_then(|rest| rest.split(',').next())
        .and_then(|tasks| tasks.trim().parse::<usize>().ok())
        .unwrap_or_else(|| panic!("no scan stage in plan:\n{explain}"));
    assert!(
        stage_tasks > 1,
        "the scan ran in {stage_tasks} task(s); the case needs a split scan:\n{explain}"
    );

    workers.abort_all();
    Ok(())
}

/// Workers and stage tasks of the tests that split every append-only scan:
/// with `bytes_per_partition = 1`, a scan of four files wants more tasks than
/// the two workers offer, so each stage of such a scan runs in two tasks.
const SPLIT_WORKERS: usize = 2;
const SPLIT_TARGET_PARTITIONS: usize = 4;
const SPLIT_FILES: i64 = 4;

/// The physical formats an append-only scan leaf is built for.
const SCAN_FORMATS: [PhysicalFormat; 2] =
    [PhysicalFormat::Parquet, PhysicalFormat::Vortex];

/// `bytes_per_partition` of the two distributed configurations the split
/// tests run under: the library default, under which this suite's
/// kilobyte-sized scans stay in one task, and one byte, which splits every
/// scan over the workers.
const SPLIT_CONFIGS: [Option<usize>; 2] = [None, Some(1)];

/// TPC-H `part` columns in table order: every filtered column sits past the
/// end of the projection a query narrows the scan to.
fn part_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("p_partkey", DataType::Int64, false),
        Field::new("p_name", DataType::Utf8, false),
        Field::new("p_brand", DataType::Utf8, false),
        Field::new("p_type", DataType::Utf8, false),
        Field::new("p_size", DataType::Int32, false),
        Field::new("p_container", DataType::Utf8, false),
    ]))
}

/// File `file` of the part table: keys `4 * file ..`, `p_size = key + 1`,
/// `Brand#12` on even rows, one `p_type` per file parity and one container
/// per row slot.
fn part_batch(file: i64) -> RecordBatch {
    let keys: Vec<i64> = (file * 4..file * 4 + 4).collect();
    let part_type = if file % 2 == 0 {
        "MEDIUM POLISHED TIN"
    } else {
        "SMALL BRUSHED COPPER"
    };
    let sizes: Vec<i32> = keys.iter().map(|key| *key as i32 + 1).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(keys)),
        Arc::new(StringArray::from(vec!["part"; 4])),
        Arc::new(StringArray::from(vec![
            "Brand#12", "Brand#45", "Brand#12", "Brand#45",
        ])),
        Arc::new(StringArray::from(vec![part_type; 4])),
        Arc::new(Int32Array::from(sizes)),
        Arc::new(StringArray::from(vec![
            "SM CASE", "SM BOX", "LG PACK", "MED BAG",
        ])),
    ];
    RecordBatch::try_new(part_schema(), columns).unwrap()
}

/// Creates an append-only table in `format` and writes `batches` to it, one
/// file each.
async fn seed_append_table(
    client: MetaDataClientRef,
    prefix: &str,
    format: PhysicalFormat,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<String> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("{prefix}_{format:?}_{suffix}").to_lowercase();
    create_table_with_file_format(
        client,
        &name,
        LakeSoulIOConfigBuilder::new().with_schema(schema).build(),
        format,
    )
    .await?;
    let table = crate::lakesoul_table::LakeSoulTable::for_name(&name).await?;
    for batch in batches {
        table.execute_upsert(batch).await?;
    }
    Ok(name)
}

/// Whether `plan` reaches a scan leaf split over the tasks of its stage
/// without leaving the stage.
fn reaches_split_leaf_within_stage(plan: &Arc<dyn ExecutionPlan>) -> bool {
    !plan.is_network_boundary()
        && (plan.is::<DistributedLeafExec>()
            || plan
                .children()
                .into_iter()
                .any(reaches_split_leaf_within_stage))
}

/// The stages of a distributed plan below its head stage.
pub(crate) fn worker_stages(
    plan: &Arc<dyn ExecutionPlan>,
) -> Vec<(usize, Arc<dyn ExecutionPlan>)> {
    let mut stages = vec![];
    plan.apply(|node| {
        if let Some(boundary) = node.as_network_boundary()
            && let Stage::Local(stage) = boundary.input_stage()
        {
            stages.push((stage.tasks, Arc::clone(&stage.plan)));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walking a physical plan cannot fail");
    stages
}

/// Asserts that no stage running in several tasks feeds a split scan into an
/// operator that requires a distribution of its input.
///
/// DataFusion plans such an operator — a `Single` aggregate, a global sort or
/// limit, the build side of a collect join — against the scan's single
/// partition, which the split hands to each task only in part, so each task
/// would compute it over its share of the rows.
fn assert_input_distributions_hold(plan: &Arc<dyn ExecutionPlan>, sql: &str) {
    let explain = display_plan_ascii(plan.as_ref(), false);
    for (tasks, stage) in worker_stages(plan) {
        if tasks < 2 {
            continue;
        }
        stage
            .apply(|node| {
                if node.is_network_boundary() {
                    return Ok(TreeNodeRecursion::Jump);
                }
                for (required, child) in node
                    .required_input_distribution()
                    .iter()
                    .zip(node.children())
                {
                    assert!(
                        matches!(required, Distribution::UnspecifiedDistribution)
                            || !reaches_split_leaf_within_stage(child),
                        "{sql}: {} requires {required} of an input split over \
                         {tasks} tasks:\n{explain}",
                        node.name(),
                    );
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("walking a physical plan cannot fail");
    }
}

/// Asserts `plan` is distributed and splits a scan over several tasks.
fn assert_scan_split_over_tasks(plan: &Arc<dyn ExecutionPlan>, sql: &str) {
    let explain = display_plan_ascii(plan.as_ref(), false);
    assert!(
        plan.is::<DistributedExec>(),
        "{sql} must be distributed:\n{explain}"
    );
    assert!(
        worker_stages(plan)
            .iter()
            .any(|(tasks, stage)| *tasks > 1 && reaches_split_leaf_within_stage(stage)),
        "{sql} must split its scan over several tasks:\n{explain}"
    );
}

/// Every operator of `plan` with the task count of the stage running it,
/// network boundaries excluded. The head stage of a distributed plan, like a
/// plan the distributed planner kept on the coordinator, runs in one task.
fn stage_nodes(plan: &Arc<dyn ExecutionPlan>) -> Vec<(usize, Arc<dyn ExecutionPlan>)> {
    let mut nodes = vec![];
    for (tasks, stage) in
        std::iter::once((1, Arc::clone(plan))).chain(worker_stages(plan))
    {
        stage
            .apply(|node| {
                if node.is_network_boundary() {
                    return Ok(TreeNodeRecursion::Jump);
                }
                nodes.push((tasks, Arc::clone(node)));
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("walking a physical plan cannot fail");
    }
    nodes
}

/// Asserts every operator of every stage still gets its input partitioned
/// and ordered as it requires, by DataFusion's own sanity check, once the
/// distributed planner has cut the plan into stages and split its scans.
///
/// The check sees partitions, which within a stage are one task's;
/// [`assert_input_distributions_hold`] covers what a stage of several tasks
/// splits between them.
fn assert_stages_keep_input_requirements(plan: &Arc<dyn ExecutionPlan>, sql: &str) {
    let explain = display_plan_ascii(plan.as_ref(), false);
    let options = ConfigOptions::default();
    for (tasks, node) in stage_nodes(plan) {
        if let Err(err) = check_plan_sanity(&node, &options.optimizer) {
            panic!(
                "{sql}: {} in a stage of {tasks} task(s) lost an input requirement: \
                 {err}\n{explain}",
                node.name()
            );
        }
    }
}

/// An ungrouped (scalar) aggregate of a physical plan.
#[derive(Debug)]
struct ScalarAggregate {
    mode: AggregateMode,
    /// Tasks of the stage running it.
    tasks: usize,
    /// Partitions DataFusion planned for the scan below it that its stage
    /// splits over tasks, if any.
    split_scan_partitions: Option<usize>,
}

impl ScalarAggregate {
    /// Whether this aggregate produces the final value: a `Final` or `Single`
    /// one must run exactly once for the value to cover every row.
    fn finalizes(&self) -> bool {
        matches!(self.mode, AggregateMode::Final | AggregateMode::Single)
    }
}

fn scalar_aggregates(plan: &Arc<dyn ExecutionPlan>) -> Vec<ScalarAggregate> {
    stage_nodes(plan)
        .into_iter()
        .filter_map(|(tasks, node)| {
            let aggregate = node.downcast_ref::<AggregateExec>()?;
            aggregate.group_expr().is_empty().then(|| ScalarAggregate {
                mode: *aggregate.mode(),
                tasks,
                split_scan_partitions: split_scan_partitions(&node),
            })
        })
        .collect()
}

/// Partitions DataFusion planned for the split scan `plan` reaches within its
/// stage: the scan as it was before the distributed planner split it over the
/// stage's tasks.
fn split_scan_partitions(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if plan.is_network_boundary() {
        return None;
    }
    if let Some(leaf) = plan.downcast_ref::<DistributedLeafExec>() {
        return Some(leaf.original().properties().partitioning.partition_count());
    }
    plan.children().into_iter().find_map(split_scan_partitions)
}

/// Asserts every merge-on-read input of `plan` is one stream sorted by
/// the complete `primary_keys` prefix.
///
/// The k-way merge deduplicates a key only when its versions surface
/// adjacently across its inputs: an input split into byte ranges fails the
/// query (`Invalid input partition count`), and one read out of order — a
/// vortex scan reads its splits concurrently unless it declares an order —
/// yields stale and duplicate rows.
///
/// A metadata-only merge-on-read scan keeps no child plans to inspect: its
/// per-unit readers and their orderings are initialized inside the node on
/// first poll (the constructor is I/O-free), so the leaf is checked for the
/// contract it exposes — it is merge-on-read, it does not advertise a global
/// primary-key order it cannot guarantee across independent buckets, and
/// every work unit still names its version files in snapshot order. Legacy
/// [`MergeParquetExec`] stages keep their input-stream check.
fn assert_merge_inputs_are_sorted_streams(
    plan: &Arc<dyn ExecutionPlan>,
    primary_keys: &[&str],
    sql: &str,
) {
    let explain = display_plan_ascii(plan.as_ref(), false);
    let mut inputs = 0;
    plan.apply(|node| {
        if let Some(scan) = node.downcast_ref::<LakeSoulScanExec>()
            && scan.is_merge_on_read()
        {
            inputs += 1;
            assert!(
                scan.properties().output_ordering().is_none(),
                "{sql}: independent buckets must not advertise global PK ordering:\n{explain}"
            );
            for unit in scan.work_units() {
                assert!(
                    !unit.files.is_empty(),
                    "{sql}: merge work unit without version files:\n{explain}"
                );
            }
        }
        if node.is::<MergeParquetExec>() {
            for input in node.children() {
                inputs += 1;
                let properties = input.properties();
                let partitions = properties.partitioning.partition_count();
                let ordering_keys = properties.output_ordering().map(|ordering| {
                    ordering
                        .iter()
                        .take(primary_keys.len())
                        .map(|sort| {
                            sort.expr
                                .downcast_ref::<Column>()
                                .map(|column| column.name())
                        })
                        .collect::<Vec<_>>()
                });
                assert!(
                    partitions == 1
                        && ordering_keys.as_ref().is_some_and(|keys| {
                            keys.iter()
                                .copied()
                                .eq(primary_keys.iter().copied().map(Some))
                        }),
                    "{sql}: merge input {} must be one stream sorted by {primary_keys:?}, \
                     has {partitions} partition(s) led by {ordering_keys:?}:\n{explain}",
                    input.name(),
                );
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walking a physical plan cannot fail");
    assert!(inputs > 0, "{sql}: no merge input to check:\n{explain}");
}

/// The scan's bucket work units are packed into `merge_nodes` merges, one per
/// task of the scan's stage; each merge runs its units on up to
/// `target_partitions` local lanes, which do not increase its distributed
/// task count.
fn assert_merge_lane_layout(
    plan: &Arc<dyn ExecutionPlan>,
    merge_nodes: usize,
    target_partitions: usize,
    sql: &str,
) -> (usize, usize) {
    let explain = display_plan_ascii(plan.as_ref(), false);
    let lane_budget = target_partitions.max(1);
    let mut nodes = 0;
    let mut units = 0;
    let mut lanes = 0;
    plan.apply(|node| {
        if let Some(merge) = node.downcast_ref::<MergeParquetExec>() {
            nodes += 1;
            let work_units = merge.work_units();
            assert!(!work_units.is_empty(), "{sql}: empty merge:\n{explain}");
            let partitions = merge.properties().partitioning.partition_count();
            assert_eq!(
                partitions,
                work_units.len().min(lane_budget),
                "{sql}: unexpected local merge lane count:\n{explain}"
            );
            assert!(
                merge.properties().output_ordering().is_none(),
                "{sql}: independent buckets must not advertise global PK ordering:\n{explain}"
            );
            let mut populated_lanes = vec![false; partitions];
            let mut input_end = 0;
            for unit in work_units {
                assert_eq!(unit.input_range.start, input_end, "{sql}:\n{explain}");
                assert!(!unit.input_range.is_empty(), "{sql}:\n{explain}");
                assert!(
                    unit.lane < partitions,
                    "{sql}: work-unit lane out of bounds:\n{explain}"
                );
                populated_lanes[unit.lane] = true;
                input_end = unit.input_range.end;
            }
            assert_eq!(input_end, merge.children().len(), "{sql}:\n{explain}");
            assert!(
                populated_lanes.into_iter().all(|populated| populated),
                "{sql}: unassigned merge lane:\n{explain}"
            );
            units += work_units.len();
            lanes += partitions;
        }
        if let Some(scan) = node.downcast_ref::<LakeSoulScanExec>()
            && scan.is_merge_on_read()
        {
            nodes += 1;
            let work_units = scan.work_units();
            assert!(!work_units.is_empty(), "{sql}: empty merge scan:\n{explain}");
            let partitions = scan.properties().partitioning.partition_count();
            assert_eq!(
                partitions,
                work_units.len().min(lane_budget),
                "{sql}: unexpected local merge lane count:\n{explain}"
            );
            assert!(
                scan.properties().output_ordering().is_none(),
                "{sql}: independent buckets must not advertise global PK ordering:\n{explain}"
            );
            let mut populated_lanes = vec![false; partitions];
            for unit in work_units {
                assert!(!unit.files.is_empty(), "{sql}: empty work unit:\n{explain}");
                assert!(
                    unit.lane < partitions,
                    "{sql}: work-unit lane out of bounds:\n{explain}"
                );
                populated_lanes[unit.lane] = true;
            }
            assert!(
                populated_lanes.into_iter().all(|populated| populated),
                "{sql}: unassigned merge lane:\n{explain}"
            );
            units += work_units.len();
            lanes += partitions;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walking a physical plan cannot fail");
    assert_eq!(nodes, merge_nodes, "{sql}:\n{explain}");
    (units, lanes)
}

/// The bucket work units the scan derives for `table`, one count per range
/// partition: a unit is a (range partition, hash bucket) pair, and the scan
/// reads the bucket id of every file from its name, so a partition has as
/// many units as its files have distinct bucket ids. A table without range
/// columns has one implicit partition, whose units are its populated buckets.
///
/// Derived from the committed files rather than assumed, because which
/// buckets a set of keys hashes into is the writer's business; the caller
/// asserts the counts the fixtures must produce.
async fn bucket_units_per_partition(
    client: MetaDataClientRef,
    table: &str,
) -> Result<Vec<usize>> {
    let files = client
        .get_data_files_by_table_name(table, "default")
        .await?;
    let mut buckets: BTreeMap<String, BTreeSet<u32>> = BTreeMap::new();
    for path in files {
        let bucket = extract_hash_bucket_id(&path).unwrap_or_else(|| {
            panic!("every data file of {table} is named with its bucket id: {path}")
        });
        let (partition_dir, _) = path.rsplit_once('/').unwrap_or_else(|| {
            panic!("data files of {table} live in a partition directory: {path}")
        });
        buckets
            .entry(partition_dir.to_string())
            .or_default()
            .insert(bucket);
    }
    Ok(buckets.into_values().map(|buckets| buckets.len()).collect())
}

/// Asserts the plan of `sql` packs the scan's `units` bucket work units into
/// `min(units, task_budget)` merges — each whole on one distributed task, each
/// input a sorted stream — and returns that merge count so the caller can
/// assert the merges really ran on that many workers.
async fn assert_bucket_packing(
    ctx: &SessionContext,
    sql: &str,
    primary_keys: &[&str],
    units: usize,
    task_budget: usize,
    lane_budget: usize,
) -> Result<usize> {
    let merges = task_budget.max(1).min(units);
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let (planned_units, _) = assert_merge_lane_layout(&plan, merges, lane_budget, sql);
    assert_eq!(
        planned_units,
        units,
        "{sql}: the scan must preserve all {units} bucket work units:\n{}",
        display_plan_ascii(plan.as_ref(), false)
    );
    assert_merge_inputs_are_sorted_streams(&plan, primary_keys, sql);
    assert_merge_units_pinned(ctx, sql, merges).await?;
    Ok(merges)
}

/// Filters on columns past the end of the scan's projection run on the
/// workers, for Parquet and Vortex scans (TPC-H q16 and q19).
///
/// The scan reads only the columns a query projects, so a filter pushed into
/// it must address those columns by the narrowed schema. Bound against the
/// table schema instead, `p_size` (q16) or `p_container` (q19) points past
/// the end of the narrowed schema and the worker rejects the plan, or into
/// another column of it.
#[test]
fn test_filters_past_the_scan_projection_run_on_workers() {
    run_distributed_test(test_filters_past_the_scan_projection_run_on_workers_inner());
}

async fn test_filters_past_the_scan_projection_run_on_workers_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (worker_urls, mut workers) = spawn_workers(SPLIT_WORKERS).await;
    let distributed = distributed_factory_with(
        client.clone(),
        worker_urls,
        SPLIT_TARGET_PARTITIONS,
        false,
    )?;
    let single_node = single_node_factory(client.clone())?;
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;

    for format in SCAN_FORMATS {
        let table = seed_append_table(
            client.clone(),
            "distributed_part",
            format,
            part_schema(),
            (0..SPLIT_FILES).map(part_batch).collect(),
        )
        .await?;
        let queries: Vec<(String, Vec<&str>)> = vec![
            (
                // q16: the scan projects p_brand, p_type, p_size.
                format!(
                    "SELECT p_brand, p_type, count(*) AS cnt, sum(p_size) AS total \
                     FROM {table} \
                     WHERE p_brand <> 'Brand#45' AND p_size IN (1, 2, 3, 5, 9, 11, 13, 16) \
                     GROUP BY p_brand, p_type"
                ),
                vec![
                    "+----------+----------------------+-----+-------+",
                    "| p_brand  | p_type               | cnt | total |",
                    "+----------+----------------------+-----+-------+",
                    "| Brand#12 | MEDIUM POLISHED TIN  | 4   | 24    |",
                    "| Brand#12 | SMALL BRUSHED COPPER | 2   | 18    |",
                    "+----------+----------------------+-----+-------+",
                ],
            ),
            (
                // q19: the scan projects p_partkey, p_brand, p_size, p_container.
                format!(
                    "SELECT p_container, count(*) AS cnt, sum(p_partkey) AS total \
                     FROM {table} \
                     WHERE p_brand = 'Brand#12' \
                       AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG') \
                       AND p_size BETWEEN 1 AND 12 \
                     GROUP BY p_container"
                ),
                vec![
                    "+-------------+-----+-------+",
                    "| p_container | cnt | total |",
                    "+-------------+-----+-------+",
                    "| SM CASE     | 3   | 12    |",
                    "+-------------+-----+-------+",
                ],
            ),
        ];
        assert_matches_single_node(&distributed, &single_node, &queries).await?;
        for (sql, _) in &queries {
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            assert_scan_split_over_tasks(&plan, sql);
            assert_input_distributions_hold(&plan, sql);
        }
    }

    workers.abort_all();
    Ok(())
}

/// `t1_schema()` rows of four files: file `r` holds `b = 100 * r + {1, 2, 3}`
/// in part 0, `+ {11, 12, 13}` in part 1 and `+ {21, 22, 23}` in part 2, so
/// `avg(b)` is 162 and only the last two files are above it.
fn split_batches() -> Vec<RecordBatch> {
    (0..SPLIT_FILES as i32)
        .map(|round| {
            batch(
                t1_schema(),
                vec![0, 0, 0, 1, 1, 1, 2, 2, 2],
                [1, 2, 3, 11, 12, 13, 21, 22, 23]
                    .iter()
                    .map(|b| round * 100 + b)
                    .collect(),
            )
        })
        .collect()
}

/// The same scalar-query values repeated 1024 times, with 72 MiB of seeded,
/// incompressible padding. The normal 16 MiB/partition configuration must
/// distribute this scan too; projection pruning must not change the task
/// count derived from the files' sizes.
fn large_split_batches() -> Vec<RecordBatch> {
    use rand::{RngCore, SeedableRng};

    let schema = Arc::new(Schema::new(vec![
        Field::new("part", DataType::Int32, false),
        Field::new("b", DataType::Int32, false),
        Field::new("padding", DataType::Binary, false),
    ]));
    let mut rng = rand::rngs::StdRng::seed_from_u64(22);
    (0..SPLIT_FILES as i32)
        .map(|round| {
            let rows = 9 * 1024;
            let mut padding = vec![0; rows * 2048];
            rng.fill_bytes(&mut padding);
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int32Array::from(
                        (0..rows)
                            .map(|row| (row / 3 % 3) as i32)
                            .collect::<Vec<_>>(),
                    )) as ArrayRef,
                    Arc::new(Int32Array::from(
                        (0..rows)
                            .map(|row| {
                                round * 100 + [1, 2, 3, 11, 12, 13, 21, 22, 23][row % 9]
                            })
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(BinaryArray::from_iter_values(
                        padding.as_chunks::<2048>().0,
                    )),
                ],
            )
            .unwrap()
        })
        .collect()
}

/// A scalar aggregate subquery over split scans (TPC-H q22 shape) aggregates
/// partially where its scan runs and finally exactly once, in both
/// distributed configurations.
///
/// The subquery's `avg` reaches every task of the outer scan through a
/// broadcast, which concatenates what every task of the producing stage
/// emits: a final aggregate run per task broadcast one partial average per
/// task and multiplied the outer counts. A scan the distributed planner
/// splits must therefore reach it planned in several partitions — a
/// `Partial` aggregate on the scan, the `Final` one behind a coalesce, which
/// closes the stage — and a scan DataFusion keeps whole must keep its
/// `Single` aggregate in one task:
///
/// - under forced splitting the session caps `repartition_file_min_size` at
///   the distributed split size, so DataFusion splits a vortex scan into
///   `target_partitions` partitions and its `Partial` aggregate runs split
///   over the workers;
/// - LakeSoul labels Parquet files compressed, which DataFusion never
///   repartitions: the scan stays one partition under a `Single` aggregate,
///   whose stage `input_distribution_single_task` keeps in one task;
/// - under the default `bytes_per_partition` the small scans stay in one
///   task, while a 72 MiB vortex scan must partially aggregate on workers;
///   both must finalize once.
#[test]
fn test_scalar_subquery_aggregates_once_over_split_scans() {
    run_distributed_test(test_scalar_subquery_aggregates_once_over_split_scans_inner());
}

async fn test_scalar_subquery_aggregates_once_over_split_scans_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (worker_urls, mut workers) = spawn_workers(SPLIT_WORKERS).await;
    let single_node = single_node_factory(client.clone())?;

    for (format, large) in [
        (PhysicalFormat::Parquet, false),
        (PhysicalFormat::Vortex, false),
        (PhysicalFormat::Vortex, true),
    ] {
        let batches = if large {
            large_split_batches()
        } else {
            split_batches()
        };
        let table = seed_append_table(
            client.clone(),
            "distributed_scalar",
            format,
            batches[0].schema(),
            batches,
        )
        .await?;
        let sql = format!(
            "SELECT part, count(*) AS cnt, sum(b) AS total FROM {table} \
             WHERE b > (SELECT avg(b) FROM {table}) GROUP BY part"
        );
        let expected = if large {
            vec![
                "+------+------+---------+",
                "| part | cnt  | total   |",
                "+------+------+---------+",
                "| 0    | 6144 | 1548288 |",
                "| 1    | 6144 | 1609728 |",
                "| 2    | 6144 | 1671168 |",
                "+------+------+---------+",
            ]
        } else {
            vec![
                "+------+-----+-------+",
                "| part | cnt | total |",
                "+------+-----+-------+",
                "| 0    | 6   | 1512  |",
                "| 1    | 6   | 1572  |",
                "| 2    | 6   | 1632  |",
                "+------+-----+-------+",
            ]
        };
        for bytes_per_partition in SPLIT_CONFIGS {
            let label = format!(
                "{format:?}, large={large}, bytes_per_partition={bytes_per_partition:?}: {sql}"
            );
            let distributed = distributed_factory_sized(
                client.clone(),
                worker_urls.clone(),
                SPLIT_TARGET_PARTITIONS,
                bytes_per_partition,
                false,
            )?;
            assert_matches_single_node(
                &distributed,
                &single_node,
                &[(sql.clone(), expected.clone())],
            )
            .await?;

            let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
            let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
            assert_input_distributions_hold(&plan, &label);
            assert_stages_keep_input_requirements(&plan, &label);
            let explain = display_plan_ascii(plan.as_ref(), false);
            let aggregates = scalar_aggregates(&plan);
            let finals: Vec<&ScalarAggregate> = aggregates
                .iter()
                .filter(|aggregate| aggregate.finalizes())
                .collect();
            assert!(
                matches!(finals.as_slice(), [only] if only.tasks == 1),
                "{label}: the scalar aggregate must be finalized exactly once, in one \
                 task: {aggregates:?}\n{explain}"
            );
            if bytes_per_partition.is_none() && !large {
                continue;
            }
            assert_scan_split_over_tasks(&plan, &label);
            if format == PhysicalFormat::Vortex || bytes_per_partition.is_some() {
                assert!(
                    finals[0].mode == AggregateMode::Final
                        && aggregates.iter().any(|aggregate| {
                            aggregate.mode == AggregateMode::Partial
                                && aggregate.tasks > 1
                                && aggregate.split_scan_partitions
                                    == Some(SPLIT_TARGET_PARTITIONS)
                        }),
                    "{label}: the scan must be split into \
                     {SPLIT_TARGET_PARTITIONS} partitions, aggregated partially in a \
                     stage of several tasks and finally once: {aggregates:?}\n{explain}"
                );
            } else {
                assert_eq!(
                    finals[0].mode,
                    AggregateMode::Single,
                    "{label}: a scan of at most one batch stays whole under a `Single` \
                     aggregate:\n{explain}"
                );
            }
        }
    }

    workers.abort_all();
    Ok(())
}

/// Operators that need their input whole or in order get it over split
/// scans, in both distributed configurations.
///
/// DataFusion puts a global Top-K or window directly on a scan it keeps in
/// one partition, which already satisfies a `SinglePartition` (and any hash)
/// requirement; when the distributed planner then splits the scan's files
/// over the tasks of its stage, such an operator in a stage of several tasks
/// computes one answer per task — a Top-K kept the top rows of every task. A
/// scan DataFusion splits instead feeds per-partition sorts into a
/// sort-preserving merge, which must stay in one task above the stage
/// boundary. Each query puts an order-dependent operator over a scan of four
/// files: a Top-K below an aggregation's hash shuffle, a window per hash
/// partition, a window over the whole input, and an ordered aggregation.
/// Rows are compared in output order, and every stage must keep its
/// operators' input distribution and ordering requirements.
#[test]
fn test_split_scans_keep_operator_input_requirements() {
    run_distributed_test(test_split_scans_keep_operator_input_requirements_inner());
}

async fn test_split_scans_keep_operator_input_requirements_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (worker_urls, mut workers) = spawn_workers(SPLIT_WORKERS).await;
    let single_node = single_node_factory(client.clone())?;

    for format in SCAN_FORMATS {
        let table = seed_append_table(
            client.clone(),
            "distributed_split",
            format,
            t1_schema(),
            split_batches(),
        )
        .await?;
        // Each query with its rows in output order, and whether a hash
        // shuffle rather than the order-dependent operator sits on its scan,
        // which then splits under forced splitting even while DataFusion
        // keeps it one partition.
        let queries: Vec<(String, Vec<&str>, bool)> = vec![
            (
                format!(
                    "SELECT part, count(*) AS cnt FROM \
                     (SELECT part, b FROM {table} ORDER BY b DESC LIMIT 4) \
                     GROUP BY part ORDER BY part"
                ),
                vec![
                    "+------+-----+",
                    "| part | cnt |",
                    "+------+-----+",
                    "| 1    | 1   |",
                    "| 2    | 3   |",
                    "+------+-----+",
                ],
                false,
            ),
            (
                format!(
                    "SELECT part, b FROM (SELECT part, b, row_number() OVER \
                     (PARTITION BY part ORDER BY b DESC) AS rn FROM {table}) \
                     WHERE rn <= 2 ORDER BY part, b"
                ),
                vec![
                    "+------+-----+",
                    "| part | b   |",
                    "+------+-----+",
                    "| 0    | 302 |",
                    "| 0    | 303 |",
                    "| 1    | 312 |",
                    "| 1    | 313 |",
                    "| 2    | 322 |",
                    "| 2    | 323 |",
                    "+------+-----+",
                ],
                true,
            ),
            (
                format!(
                    "SELECT b, sum(b) OVER (ORDER BY b ROWS BETWEEN UNBOUNDED \
                     PRECEDING AND CURRENT ROW) AS running FROM {table} \
                     ORDER BY b LIMIT 4"
                ),
                vec![
                    "+----+---------+",
                    "| b  | running |",
                    "+----+---------+",
                    "| 1  | 1       |",
                    "| 2  | 3       |",
                    "| 3  | 6       |",
                    "| 11 | 17      |",
                    "+----+---------+",
                ],
                false,
            ),
            (
                format!(
                    "SELECT part, count(*) AS cnt, max(b) AS top FROM {table} \
                     GROUP BY part ORDER BY part"
                ),
                vec![
                    "+------+-----+-----+",
                    "| part | cnt | top |",
                    "+------+-----+-----+",
                    "| 0    | 12  | 303 |",
                    "| 1    | 12  | 313 |",
                    "| 2    | 12  | 323 |",
                    "+------+-----+-----+",
                ],
                true,
            ),
        ];
        let expected: Vec<(String, Vec<&str>)> = queries
            .iter()
            .map(|(sql, rows, _)| (sql.clone(), rows.clone()))
            .collect();
        for bytes_per_partition in SPLIT_CONFIGS {
            let distributed = distributed_factory_sized(
                client.clone(),
                worker_urls.clone(),
                SPLIT_TARGET_PARTITIONS,
                bytes_per_partition,
                false,
            )?;
            assert_matches_single_node_ordered(&distributed, &single_node, &expected)
                .await?;
            let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
            for (sql, _, shuffles_scan) in &queries {
                let label = format!(
                    "{format:?}, bytes_per_partition={bytes_per_partition:?}: {sql}"
                );
                let plan = ctx.sql(sql).await?.create_physical_plan().await?;
                assert_input_distributions_hold(&plan, &label);
                assert_stages_keep_input_requirements(&plan, &label);
                if bytes_per_partition.is_some()
                    && (format == PhysicalFormat::Vortex || *shuffles_scan)
                {
                    assert_scan_split_over_tasks(&plan, &label);
                }
            }
        }
    }

    workers.abort_all();
    Ok(())
}

/// Rows per range partition in the first file round of
/// [`seed_merge_split_table`]: more than a batch, so DataFusion's
/// exact-statistics gate does not keep a merge input whole, and over 1 MiB of
/// incompressible values, so the default `repartition_file_min_size` does not
/// either.
const MERGE_SPLIT_KEYS: i64 = 200_000;

/// `part, id, v`: `id` is the primary key, `part` a range partition.
fn merge_split_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("part", DataType::Int32, false),
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// Rows `(part, id, value(id))` for every id of `ids` in range partitions 0
/// and 1.
fn merge_split_batch(ids: &[i64], value: impl Fn(i64) -> i64) -> RecordBatch {
    let parts: Vec<i32> = [0, 1]
        .into_iter()
        .flat_map(|part| std::iter::repeat_n(part, ids.len()))
        .collect();
    let ids = [ids, ids].concat();
    let values: Vec<i64> = ids.iter().map(|id| value(*id)).collect();
    RecordBatch::try_new(
        merge_split_schema(),
        vec![
            Arc::new(Int32Array::from(parts)) as ArrayRef,
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .unwrap()
}

/// Creates a primary-key table in `format` with two range partitions of two
/// files each: every key below [`MERGE_SPLIT_KEYS`] with a scrambled value,
/// then every even key again with `v = id`.
async fn seed_merge_split_table(
    client: MetaDataClientRef,
    format: PhysicalFormat,
) -> Result<String> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_merge_split_{format:?}_{suffix}").to_lowercase();
    create_table_with_file_format(
        client,
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(merge_split_schema())
            .with_primary_keys(vec!["id".to_string()])
            .with_range_partitions(vec!["part".to_string()])
            .build(),
        format,
    )
    .await?;
    let table = crate::lakesoul_table::LakeSoulTable::for_name(&name).await?;
    let keys: Vec<i64> = (0..MERGE_SPLIT_KEYS).collect();
    // A multiplicative scramble: incompressible, and `v != id` for every
    // key but 0.
    table
        .execute_upsert(merge_split_batch(&keys, |id| {
            id.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64)
        }))
        .await?;
    let even: Vec<i64> = keys.iter().copied().step_by(2).collect();
    table
        .execute_upsert(merge_split_batch(&even, |id| id))
        .await?;
    Ok(name)
}

/// Merge-on-read inputs stay one sorted stream each, in both distributed
/// configurations, so every merge sees all versions of its keys in order.
///
/// `EnforceDistribution` byte-splits a repartitionable file scan of at least
/// `repartition_file_min_size` bytes into `target_partitions` ranges,
/// whatever its parent consumes, and forced splitting lowers that threshold
/// to a few bytes. A merge input split that way failed the query (`Invalid
/// input partition count 4`), and a vortex input read out of order emitted
/// duplicate keys. The first-round files hold more than a batch of rows and
/// over 1 MiB each, so neither DataFusion's exact-statistics gate nor the
/// default threshold keeps them whole: the inputs' declared partitioning
/// must. Half the keys have two versions; the counts must see every key
/// once, with its latest value, and each range partition's merge must run in
/// one task.
#[test]
fn test_merge_inputs_stay_sorted_streams() {
    run_distributed_test(test_merge_inputs_stay_sorted_streams_inner());
}

async fn test_merge_inputs_stay_sorted_streams_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (worker_urls, mut workers) = spawn_workers(SPLIT_WORKERS).await;
    let single_node = single_node_factory(client.clone())?;

    for format in SCAN_FORMATS {
        let table = seed_merge_split_table(client.clone(), format).await?;
        let queries: Vec<(String, Vec<&str>)> = vec![
            (
                format!(
                    "SELECT part, count(*) AS cnt, count(DISTINCT id) AS keys, \
                     sum(CASE WHEN v = id THEN 1 ELSE 0 END) AS updated \
                     FROM {table} WHERE id > 100 GROUP BY part ORDER BY part"
                ),
                vec![
                    "+------+--------+--------+---------+",
                    "| part | cnt    | keys   | updated |",
                    "+------+--------+--------+---------+",
                    "| 0    | 199899 | 199899 | 99949   |",
                    "| 1    | 199899 | 199899 | 99949   |",
                    "+------+--------+--------+---------+",
                ],
            ),
            (
                format!("SELECT count(*) AS cnt FROM {table}"),
                vec![
                    "+--------+",
                    "| cnt    |",
                    "+--------+",
                    "| 400000 |",
                    "+--------+",
                ],
            ),
            (
                format!(
                    "SELECT part, id, v FROM {table} WHERE v = id \
                     ORDER BY id DESC, part LIMIT 4"
                ),
                vec![
                    "+------+--------+--------+",
                    "| part | id     | v      |",
                    "+------+--------+--------+",
                    "| 0    | 199998 | 199998 |",
                    "| 1    | 199998 | 199998 |",
                    "| 0    | 199996 | 199996 |",
                    "| 1    | 199996 | 199996 |",
                    "+------+--------+--------+",
                ],
            ),
        ];
        for bytes_per_partition in SPLIT_CONFIGS {
            let distributed = distributed_factory_sized(
                client.clone(),
                worker_urls.clone(),
                SPLIT_TARGET_PARTITIONS,
                bytes_per_partition,
                false,
            )?;
            assert_matches_single_node_ordered(&distributed, &single_node, &queries)
                .await?;
            let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
            for (sql, _) in &queries {
                let label = format!(
                    "{format:?}, bytes_per_partition={bytes_per_partition:?}: {sql}"
                );
                let plan = ctx.sql(sql).await?.create_physical_plan().await?;
                assert_eq!(
                    count_merge_nodes(&plan),
                    2,
                    "{label}: two ranges over two workers make one merge per task:\n{}",
                    display_plan_ascii(plan.as_ref(), false)
                );
                assert_eq!(
                    assert_merge_lane_layout(&plan, 2, SPLIT_TARGET_PARTITIONS, &label),
                    (2, 2),
                    "{label}: each single-bucket range has one work unit and lane"
                );
                assert_merge_inputs_are_sorted_streams(&plan, &["id"], &label);
                assert_input_distributions_hold(&plan, &label);
                assert_stages_keep_input_requirements(&plan, &label);
                // The one-task cap is independent of local output lanes.
                // Forced splitting must distribute the plan, while keeping
                // every range's complete merge subtree in one task.
                if bytes_per_partition.is_some() || plan.is::<DistributedExec>() {
                    assert_merge_units_pinned(&ctx, sql, 2).await?;
                }
            }
        }
    }

    workers.abort_all();
    Ok(())
}

/// One row of the distribution matrix: a query over one LakeSoul table shape
/// and the physical plan it must produce.
struct ShapeCase {
    /// Table shape under test, used in assertion messages.
    shape: &'static str,
    sql: String,
    /// Whether the distributed planner must wrap the plan in `DistributedExec`.
    distributed: bool,
    /// How many merge nodes the plan must contain — one per distributed task
    /// of the scan's stage, at most one per range partition — not how many
    /// bucket work units or local output lanes they hold.
    merge_nodes: usize,
}

/// One fresh table per shape of the distribution matrix.
struct ShapeTables {
    flat_append: String,
    flat_pk: String,
    partitioned_append: String,
    partitioned_pk: String,
    single_partition_pk: String,
    empty_pk: String,
}

/// `part, id, v` — `part` is the range partition of the partitioned shapes,
/// `id` the primary key of the primary-key shapes, `v` a value column.
fn shape_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("part", DataType::Int32, false),
        Field::new("id", DataType::Int32, false),
        Field::new("v", DataType::Int32, false),
    ]))
}

/// Three rows per range-partition value; `round` makes every key appear in a
/// second file so primary-key tables need a real merge-on-read.
fn shape_batch(round: i32, parts: &[i32]) -> RecordBatch {
    let mut batch_parts = vec![];
    let mut ids = vec![];
    let mut values = vec![];
    for &part in parts {
        for row in 0..3 {
            batch_parts.push(part);
            ids.push(part * 10 + row);
            values.push(round * 100 + part * 10 + row);
        }
    }
    RecordBatch::try_new(
        shape_schema(),
        vec![
            Arc::new(Int32Array::from(batch_parts)) as ArrayRef,
            Arc::new(Int32Array::from(ids)) as ArrayRef,
            Arc::new(Int32Array::from(values)) as ArrayRef,
        ],
    )
    .unwrap()
}

/// Creates the six matrix tables; all but `empty_pk` get two versions of the
/// same keys written through the normal upsert path.
///
/// For the partitioned shapes a single upsert covers all three range
/// partitions, so each of them holds one work unit, i.e. one `MergeParquetExec`
/// or one scan leaf per partition value.
async fn seed_shape_matrix(client: MetaDataClientRef) -> Result<ShapeTables> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let tables = ShapeTables {
        flat_append: format!("distributed_shape_flat_append_{suffix}"),
        flat_pk: format!("distributed_shape_flat_pk_{suffix}"),
        partitioned_append: format!("distributed_shape_part_append_{suffix}"),
        partitioned_pk: format!("distributed_shape_part_pk_{suffix}"),
        single_partition_pk: format!("distributed_shape_single_part_pk_{suffix}"),
        empty_pk: format!("distributed_shape_empty_pk_{suffix}"),
    };

    let shapes: [(&str, &[&str], &[&str]); 6] = [
        (&tables.flat_append, &[], &[]),
        (&tables.flat_pk, &["id"], &[]),
        (&tables.partitioned_append, &[], &["part"]),
        (&tables.partitioned_pk, &["id"], &["part"]),
        (&tables.single_partition_pk, &["id"], &["part"]),
        (&tables.empty_pk, &["id"], &[]),
    ];
    for (name, primary_keys, range_partitions) in shapes {
        create_distributed_table(
            client.clone(),
            name,
            LakeSoulIOConfigBuilder::new()
                .with_schema(shape_schema())
                .with_primary_keys(primary_keys.iter().map(|k| k.to_string()).collect())
                .with_range_partitions(
                    range_partitions.iter().map(|p| p.to_string()).collect(),
                )
                .build(),
        )
        .await?;
    }

    for name in [
        &tables.flat_append,
        &tables.flat_pk,
        &tables.partitioned_append,
        &tables.partitioned_pk,
    ] {
        let table = crate::lakesoul_table::LakeSoulTable::for_name(name).await?;
        table.execute_upsert(shape_batch(0, &[0, 1, 2])).await?;
        table.execute_upsert(shape_batch(1, &[0, 1, 2])).await?;
    }

    // A range-partitioned primary-key table with a single populated range
    // partition: one merge work unit, which must stay on the coordinator.
    let table =
        crate::lakesoul_table::LakeSoulTable::for_name(&tables.single_partition_pk)
            .await?;
    table.execute_upsert(shape_batch(0, &[0])).await?;
    table.execute_upsert(shape_batch(1, &[0])).await?;

    Ok(tables)
}

/// One identical `GROUP BY` per shape: the only variable is the scan leaf the
/// table shape produces.
fn shape_matrix_cases(tables: &ShapeTables) -> Vec<ShapeCase> {
    let group_by =
        |table: &str| format!("SELECT id, count(*) AS c FROM {table} GROUP BY id");
    vec![
        ShapeCase {
            shape: "append-only, no range partition",
            sql: group_by(&tables.flat_append),
            distributed: true,
            merge_nodes: 0,
        },
        ShapeCase {
            shape: "primary key, no range partition",
            sql: group_by(&tables.flat_pk),
            distributed: false,
            merge_nodes: 1,
        },
        ShapeCase {
            shape: "append-only, range partitioned",
            sql: group_by(&tables.partitioned_append),
            distributed: true,
            merge_nodes: 0,
        },
        ShapeCase {
            shape: "primary key, range partitioned",
            sql: group_by(&tables.partitioned_pk),
            distributed: true,
            merge_nodes: 3,
        },
        // A range predicate reaches `scan` for metadata pruning, so the
        // three work units collapse to the one with `part = 0` and the plan
        // stays on the coordinator. The unsafe value predicate must not
        // prevent that pruning (conjunctions are classified per conjunct).
        ShapeCase {
            shape: "primary key, range partitioned, range filter",
            sql: format!(
                "SELECT id, count(*) AS c FROM {} WHERE part = 0 GROUP BY id",
                tables.partitioned_pk
            ),
            distributed: false,
            merge_nodes: 1,
        },
        ShapeCase {
            shape: "primary key, range partitioned, range filter and value filter",
            sql: format!(
                "SELECT id, count(*) AS c FROM {} WHERE part = 0 AND v > 0 GROUP BY id",
                tables.partitioned_pk
            ),
            distributed: false,
            merge_nodes: 1,
        },
        ShapeCase {
            shape: "primary key, range partitioned, single populated partition",
            sql: group_by(&tables.single_partition_pk),
            distributed: false,
            merge_nodes: 1,
        },
        ShapeCase {
            shape: "primary key, empty table",
            sql: group_by(&tables.empty_pk),
            distributed: false,
            merge_nodes: 0,
        },
    ]
}

/// Counts merge nodes, not their bucket work units or lanes.
///
/// Both the metadata-only scan leaf (`LakeSoulScanExec` with
/// `is_merge_on_read`) and the legacy `MergeParquetExec` name a merge; the
/// table provider emits one node per packed unit group either way.
///
/// Network boundaries expose the plan of their local stage as a child, so a
/// single walk reaches the merge operators of distributed stages as well.
pub(super) fn count_merge_nodes(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let mut count = 0;
    plan.apply(|node| {
        if node.is::<MergeParquetExec>()
            || node
                .downcast_ref::<LakeSoulScanExec>()
                .is_some_and(|scan| scan.is_merge_on_read())
        {
            count += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walking a physical plan cannot fail");
    count
}

/// Plans `case.sql` without executing it and asserts the distribution decision
/// and the scan leaf it was made on.
async fn assert_plan_shape(ctx: &SessionContext, case: &ShapeCase) -> Result<()> {
    let plan = ctx.sql(&case.sql).await?.create_physical_plan().await?;
    let distributed = plan.is::<DistributedExec>();
    let explain = display_plan_ascii(plan.as_ref(), false);
    assert_eq!(
        distributed, case.distributed,
        "{}: distributed={distributed}, expected {}\n{explain}",
        case.shape, case.distributed,
    );
    assert_eq!(
        count_merge_nodes(&plan),
        case.merge_nodes,
        "{}: unexpected merge nodes\n{explain}",
        case.shape,
    );
    Ok(())
}

/// Plans one query per LakeSoul table shape and pins whether the distributed
/// planner distributes it, without executing anything.
/// An append-only leaf is a plain file scan the planner splits over tasks.
/// Primary-key tables merge instead: their bucket work units are packed into
/// merges, one per task of the scan stage (capped at one task each), and each
/// merge holds whole units. These fixtures populate one bucket per range
/// partition, so three ranges over three workers make three merges. A union
/// preserves distribution across merges. The assertions are structural —
/// `DistributedExec` or not, and how many merge nodes the plan holds — so they
/// do not depend on file names, stage ids or plan formatting.
#[test]
fn test_distribution_matrix_by_table_shape() {
    run_distributed_test(test_distribution_matrix_by_table_shape_inner());
}

async fn test_distribution_matrix_by_table_shape_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let tables = seed_shape_matrix(client.clone()).await?;

    let (worker_urls, mut workers) = spawn_workers(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    for case in shape_matrix_cases(&tables) {
        assert_plan_shape(&ctx, &case).await?;
    }

    workers.abort_all();
    Ok(())
}

/// A single worker gets two tasks per stage by default. Append-only scans
/// byte-split into those tasks; primary-key scans pack whole work units into
/// at most two merges. Shapes with one work unit still stay on the coordinator,
/// because a one-task stage has no network boundary to preserve.
#[test]
fn test_single_worker_gets_two_tasks_for_splittable_shapes() {
    run_distributed_test(test_single_worker_gets_two_tasks_for_splittable_shapes_inner());
}

async fn test_single_worker_gets_two_tasks_for_splittable_shapes_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let tables = seed_shape_matrix(client.clone()).await?;

    let (worker_urls, mut workers) = spawn_workers(1).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    for case in shape_matrix_cases(&tables) {
        let (distributed, merge_nodes) = match case.shape {
            "append-only, no range partition" => (true, 0),
            "primary key, no range partition" => (false, 1),
            "append-only, range partitioned" => (true, 0),
            "primary key, range partitioned" => (true, 2),
            "primary key, range partitioned, range filter" => (false, 1),
            "primary key, range partitioned, range filter and value filter" => (false, 1),
            "primary key, range partitioned, single populated partition" => (false, 1),
            "primary key, empty table" => (false, 0),
            other => panic!("unexpected shape case {other:?}"),
        };
        let case = ShapeCase {
            distributed,
            merge_nodes,
            ..case
        };
        assert_plan_shape(&ctx, &case).await?;
    }

    workers.abort_all();
    Ok(())
}

/// Whether any distributed stage hands a worker a plan that scans a vortex
/// file.
///
/// This is the part of the plan a worker must decode. An append-only scan
/// scales into one variant per task inside a `DistributedLeafExec`, which
/// exposes them through `variants()` rather than as children; a merge-on-read
/// scan keeps whole work units and is not scaled, so each task's
/// `LakeSoulScanExec` is an ordinary child of the stage's union, reached by
/// the plain walk below.
fn worker_variants_scan_vortex(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut found = false;
    plan.apply(|node| {
        if let Some(leaf) = node.downcast_ref::<DistributedLeafExec>()
            && leaf.variants().iter().any(contains_vortex_scan)
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        if contains_vortex_scan(node) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walking a physical plan cannot fail");
    found
}

/// Whether `plan` reads a vortex file anywhere.
///
/// A metadata-only scan names its files' physical format instead of building
/// a `VortexSource`, so both leaf shapes count.
fn contains_vortex_scan(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut found = false;
    plan.apply(|node| {
        if let Some(exec) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>()
            && config.file_source().is::<VortexSource>()
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let Some(scan) = node.downcast_ref::<LakeSoulScanExec>()
            && scan.work_units().iter().any(|unit| {
                unit.files.iter().any(|file| {
                    matches!(
                        file.physical_format,
                        PhysicalFormat::Vortex | PhysicalFormat::VortexCompact
                    )
                })
            })
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walking a physical plan cannot fail");
    found
}

/// A distributed query over vortex tables runs on the workers.
///
/// A vortex scan leaf has no `try_to_proto` hook, so it crosses the wire
/// through the vortex codec that `user_codecs` registers on the coordinator
/// *and* every worker. Both shapes that send a scan to a worker are covered:
/// an append-only table whose scan fans out over the stage's tasks, and a
/// primary-key table whose three merge work units merge in the workers.
///
/// The results are asserted against a single-node session, the plan against
/// `DistributedExec`, and the worker-side task variants against a vortex scan
/// leaf — with `fallback_to_local = false`, so a coordinator-only fallback
/// cannot make this pass.
#[test]
fn test_vortex_tables_run_on_the_workers() {
    run_distributed_test(test_vortex_tables_run_on_the_workers_inner());
}

async fn test_vortex_tables_run_on_the_workers_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let append = seed_vortex_append_table(client.clone()).await?;
    let partitioned_pk = seed_vortex_pk_table(client.clone()).await?;

    let (worker_urls, mut workers) = spawn_workers(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;
    let single_node = single_node_factory(client.clone())?;

    #[rustfmt::skip]
    let queries: Vec<(String, Vec<&str>)> = vec![
        (
            format!(
                "SELECT part, count(*) AS cnt FROM {append} GROUP BY part ORDER BY part"
            ),
            VORTEX_APPEND_COUNTS.to_vec(),
        ),
        // Three range partitions, three keys each, two file versions per key:
        // only a real merge-on-read yields 3 rows per partition.
        (
            format!(
                "SELECT part, count(*) AS cnt FROM {partitioned_pk} \
                 GROUP BY part ORDER BY part"
            ),
            vec![
                "+------+-----+",
                "| part | cnt |",
                "+------+-----+",
                "| 0    | 3   |",
                "| 1    | 3   |",
                "| 2    | 3   |",
                "+------+-----+",
            ],
        ),
    ];
    assert_matches_single_node(&distributed, &single_node, &queries).await?;

    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    for (sql, _) in &queries {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        let explain = display_plan_ascii(plan.as_ref(), false);
        assert!(plan.is::<DistributedExec>(), "not distributed:\n{explain}");
        assert!(
            worker_variants_scan_vortex(&plan),
            "no worker task was handed a vortex scan:\n{explain}"
        );
    }

    workers.abort_all();
    Ok(())
}

/// Creates the append-only table the vortex tests read: no primary key,
/// no range partition, two files of `t1_schema()` rows.
async fn seed_vortex_append_table(client: MetaDataClientRef) -> Result<String> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_vortex_append_{suffix}");
    create_table_with_file_format(
        client,
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(t1_schema())
            .build(),
        PhysicalFormat::Vortex,
    )
    .await?;
    let table = crate::lakesoul_table::LakeSoulTable::for_name(&name).await?;
    table
        .execute_upsert(batch(
            t1_schema(),
            vec![0, 0, 0, 1, 1, 1, 2, 2, 2],
            vec![1, 2, 3, 11, 12, 13, 21, 22, 23],
        ))
        .await?;
    table
        .execute_upsert(batch(
            t1_schema(),
            vec![0, 0, 0, 1, 1, 1, 2, 2, 2],
            vec![4, 5, 6, 14, 15, 16, 24, 25, 26],
        ))
        .await?;
    Ok(name)
}

/// Rows per range partition of `seed_vortex_append_table`'s table: append-only,
/// so both rounds stay visible.
const VORTEX_APPEND_COUNTS: &[&str] = &[
    "+------+-----+",
    "| part | cnt |",
    "+------+-----+",
    "| 0    | 6   |",
    "| 1    | 6   |",
    "| 2    | 6   |",
    "+------+-----+",
];

/// Creates a range-partitioned primary-key vortex table with two versions of
/// every key: three merge work units, the shape the distributed planner
/// distributes as a union of merge operators.
async fn seed_vortex_pk_table(client: MetaDataClientRef) -> Result<String> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_vortex_pk_{suffix}");
    create_table_with_file_format(
        client,
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(shape_schema())
            .with_primary_keys(vec!["id".to_string()])
            .with_range_partitions(vec!["part".to_string()])
            .build(),
        PhysicalFormat::Vortex,
    )
    .await?;
    let table = crate::lakesoul_table::LakeSoulTable::for_name(&name).await?;
    table.execute_upsert(shape_batch(0, &[0, 1, 2])).await?;
    table.execute_upsert(shape_batch(1, &[0, 1, 2])).await?;
    Ok(name)
}

/// A vortex table whose plan the distributed planner keeps single-node still
/// runs.
///
/// A primary-key table without range partitions has one merge work unit, which
/// is pinned to one task, and the boundary above it is elided
/// (`test_distribution_matrix_by_table_shape`), so the merge operator reads
/// vortex files on the coordinator. The gate checks worker stages only, so such
/// a plan is never refused for the file format it reads.
#[test]
fn test_vortex_table_runs_when_no_stage_is_sent() {
    run_distributed_test(test_vortex_table_runs_when_no_stage_is_sent_inner());
}

async fn test_vortex_table_runs_when_no_stage_is_sent_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_vortex_local_{suffix}");
    create_table_with_file_format(
        client.clone(),
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(pk_schema())
            .with_primary_keys(vec!["id".to_string()])
            .build(),
        PhysicalFormat::Vortex,
    )
    .await?;
    upsert_pk(&name, vec![1, 2, 3], vec![10, 20, 30]).await?;
    upsert_pk(&name, vec![2, 3, 4], vec![200, 300, 400]).await?;

    let (worker_urls, mut workers) = spawn_workers(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;

    let sql = format!("SELECT id, v FROM {name} ORDER BY id");
    let plan = ctx
        .sql(&format!("EXPLAIN ANALYZE {sql}"))
        .await?
        .collect()
        .await?;
    let explain = datafusion::arrow::util::pretty::pretty_format_batches(&plan)
        .unwrap()
        .to_string();
    assert!(
        !explain.contains("DistributedExec"),
        "this shape must stay on the coordinator:\n{explain}"
    );

    let batches = ctx.sql(&sql).await?.collect().await?;
    assert_batches_eq(
        &sql,
        &[
            "+----+-----+",
            "| id | v   |",
            "+----+-----+",
            "| 1  | 10  |",
            "| 2  | 200 |",
            "| 3  | 300 |",
            "| 4  | 400 |",
            "+----+-----+",
        ],
        &batches,
    );

    workers.abort_all();
    Ok(())
}

/// Like `spawn_workers`, but exposes each worker's observability service, so
/// tests can count initialized tasks (see [`wait_until_no_initialized_tasks`]).
async fn spawn_observable_workers(workers: usize) -> (Vec<String>, JoinSet<()>) {
    let mut urls = Vec::new();
    let mut join_set = JoinSet::new();
    for _ in 0..workers {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("http://127.0.0.1:{port}");
        urls.push(url.clone());
        let options = LakeSoulWorkerOptions {
            core_args: CoreArgs::default(),
            memory_pool: ExecutionMemoryArgs::default().create_pool(),
            memory_monitor: None,
            admission: Default::default(),
            status_heartbeat_interval: std::time::Duration::from_secs(1),
        };
        let worker = crate::distributed::lakesoul_worker(&options).unwrap();
        let observability = worker.with_observability_service(Arc::new(
            crate::distributed::StaticWorkerResolver::new(vec![url])
                .expect("worker url is well formed"),
        ));
        join_set.spawn(async move {
            let incoming = TcpListenerStream::new(listener);
            tonic::transport::Server::builder()
                .add_service(worker.into_worker_server())
                .add_service(observability)
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
    }
    (urls, join_set)
}

/// Streams `rows` of `(part, b)` into an append-only range-partitioned table
/// through the normal upsert path, one call per file, and returns the table
/// name and the row count written.
async fn seed_large_table(
    client: MetaDataClientRef,
    rows_per_call: usize,
    calls: usize,
) -> Result<(String, usize)> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_cancel_t_{suffix}");
    create_distributed_table(
        client.clone(),
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(t1_schema())
            .with_range_partitions(vec!["part".to_string()])
            .build(),
    )
    .await?;
    let table = crate::lakesoul_table::LakeSoulTable::for_name(&name).await?;
    for _ in 0..calls {
        let rows = rows_per_call;
        let part: Vec<i32> = (0..rows).map(|i| (i % 3) as i32).collect();
        let b: Vec<i32> = (0..rows).map(|i| i as i32).collect();
        table.execute_upsert(batch(t1_schema(), part, b)).await?;
    }
    Ok((name, rows_per_call * calls))
}

#[test]
fn test_dropping_a_running_distributed_stream_stops_the_workers() {
    run_distributed_test(
        test_dropping_a_running_distributed_stream_stops_the_workers_inner(),
    );
}

/// A distributed stream dropped mid-execution must stop the worker tasks
/// promptly — for a streaming head stage and for a blocked one.
///
/// This is the mechanism the PG adapter's statement cancellation relies on:
/// `CancellableRows` reports `57014` and drops the wrapped DataFusion stream,
/// and the coordinator turns that drop into the end of the coordinator→worker
/// channels (see `postgres_lakesoul::cancel`). Verified here end to end over
/// real gRPC workers:
///
/// - First a bare scan, so the coordinator's head stage streams batches
///   continuously and the dropped stream is observed by the stage pump at its
///   next batch. (An aggregating or sorted head stage emits nothing until the
///   scan is over, and would only observe the drop then.)
/// - Then head stages that aggregate, join and sort. Not polling the stream
///   proves nothing by itself: the head stage is pumped in the background, so
///   a single-batch result can land in its output buffer and the query can
///   finish normally while the tasks drain on their own. Instead, each query
///   runs on fresh gated workers whose first file read is parked at a gate
///   that never opens — the arrival counters show the reads are blocked
///   mid-flight — so the input provably cannot finish and only the drop's
///   cancellation can drain the tasks, checked while the gate is still
///   closed. (A planner that blocks its head stage until the input ends is
///   covered by the same mechanism a fortiori.)
/// - Each dispatched stage task holds one worker task entry, invalidated when
///   the worker sees the coordinator channel's EOS that the drop triggers. A
///   leaked cancellation cannot normalize them otherwise: a worker task left
///   running is backpressured — the cancelled query never reads another
///   batch — so it never completes on its own and the entry survives its
///   ten-minute TTL.
/// - Therefore, after each drop, no worker may still hold an initialized task
///   within seconds, and the workers must stay usable.
///
/// `GetTaskProgress` only reports initialized entries holding a plan.
/// `Worker::tasks_running()` instead counts every cache entry: after EOS
/// cleanup, a late `ExecuteTask` can recreate an empty entry that waits for a
/// plan and lingers until the ten-minute TTI. Such an entry has no execution
/// plan, so it must not be mistaken for a leaked initialized task.
async fn test_dropping_a_running_distributed_stream_stops_the_workers_inner() -> Result<()>
{
    let client = Arc::new(MetaDataClient::from_env().await?);
    // Four million rows: the scan outlasts the first batch by far, and its
    // buffered batches far exceed every boundary buffer, so a task left
    // running after the drop stays backpressured instead of finishing.
    let (t, expected_rows) = seed_large_table(client.clone(), 2_000_000, 2).await?;

    let (worker_urls, mut workers) = spawn_observable_workers(WORKER_COUNT).await;
    let mut observers = connect_observers(&worker_urls).await?;
    let factory = distributed_factory(client.clone(), worker_urls, false)?;
    let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;

    let mut stream = ctx
        .sql(&format!("SELECT part, b FROM {t}"))
        .await?
        .execute_stream()
        .await?;
    // The first batch proves execution started; the same observation used
    // after cancellation must see initialized plans before the drop.
    drop(stream.next().await.unwrap()?);
    let mut dispatched = 0;
    for observer in &mut observers {
        dispatched += initialized_tasks(observer).await?;
    }
    assert!(
        dispatched > 0,
        "the scan stage must be dispatched while the first batch arrives, got {dispatched}"
    );

    // The cancellation mechanism under test: drop the stream while the scan
    // is still running.
    drop(stream);

    for (index, observer) in observers.iter_mut().enumerate() {
        wait_until_no_initialized_tasks(observer, &format!("scan worker {index}"))
            .await?;
    }

    // The workers are still usable afterwards: a fresh distributed query
    // over the same table returns the full count.
    assert_count(
        &ctx,
        &t,
        expected_rows as i64,
        "a query after the cancelled one must see every row",
    )
    .await?;

    // The same cancellation for head stages that do more than stream a scan:
    // a `GROUP BY`, a join feeding a count, and a sorted Top-K with an
    // `OFFSET`. Not polling the stream proves nothing by itself: the head
    // stage is pumped in the background, so a single-batch result can land in
    // its output buffer and the query can finish normally on its own — the
    // tasks then drain without any cancellation. Instead, each query runs on
    // fresh gated workers whose first file read is parked at a gate that
    // never opens: the input provably cannot finish, so only the drop's
    // cancellation can release the initialized plans — checked while the
    // gate is still closed.
    let small = format!(
        "distributed_cancel_small_{}",
        TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst)
    );
    create_distributed_table(
        client.clone(),
        &small,
        LakeSoulIOConfigBuilder::new()
            .with_schema(t1_schema())
            .with_range_partitions(vec!["part".to_string()])
            .build(),
    )
    .await?;
    crate::lakesoul_table::LakeSoulTable::for_name(&small)
        .await?
        .execute_upsert(batch(t1_schema(), vec![0, 1, 2], vec![0, 1, 2]))
        .await?;

    for sql in [
        format!("SELECT part, count(*) AS c FROM {t} GROUP BY part"),
        format!("SELECT count(*) AS c FROM {t} a JOIN {small} b ON a.part = b.part"),
        format!("SELECT part, b FROM {t} ORDER BY b DESC LIMIT 5 OFFSET 2"),
    ] {
        let (_gate_tx, gate_rx) = tokio::sync::watch::channel(false);
        let (worker_urls, arrived, _handles, mut workers) =
            spawn_gated_workers(WORKER_COUNT, gate_rx).await;
        let mut observers = connect_observers(&worker_urls).await?;
        let factory = distributed_factory(client.clone(), worker_urls, false)?;
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
        let stream = ctx.sql(&sql).await?.execute_stream().await?;
        // Three scan tasks over three workers are assigned to consecutive
        // worker URLs modulo the worker count, so each worker holds one task;
        // each parks its first read at the still closed gate. Otherwise the
        // helper panics at the deadline.
        wait_until_all_reached(&arrived, "head-stage cancellation worker").await;
        for (index, observer) in observers.iter_mut().enumerate() {
            assert!(
                initialized_tasks(observer).await? > 0,
                "head-stage worker {index} must hold a plan while its read is gated"
            );
        }
        // The mechanism under test: drop the stream while every worker's task
        // is parked mid-read, the gate still closed — no task can finish
        // naturally, so reaching zero proves the drop cancelled them.
        drop(stream);
        for (index, observer) in observers.iter_mut().enumerate() {
            wait_until_no_initialized_tasks(
                observer,
                &format!("head-stage worker {index}"),
            )
            .await?;
        }
        // Recovery on the very workers whose tasks were just cancelled: the
        // gate stays closed, but each worker's first read already passed it,
        // so a fresh query must return the full count.
        assert_count(
            &ctx,
            &t,
            expected_rows as i64,
            "a query after the cancelled one must see every row",
        )
        .await?;
        workers.abort_all();
    }

    // The workers are still usable afterwards: a fresh distributed query
    // over the same table returns the full count.
    assert_count(
        &ctx,
        &t,
        expected_rows as i64,
        "a query after the cancelled ones must see every row",
    )
    .await?;

    workers.abort_all();
    Ok(())
}
/// A worker store that serves one read and then fails subsequent reads.
///
/// `fail_enabled` is the fault's kill switch: cleared, the store goes back to
/// serving reads normally, so a test can verify that the system recovers once
/// the fault is removed instead of pinning every worker's session to a
/// permanently broken store.
#[derive(Debug)]
struct FailAfterFirstRead {
    inner: Arc<dyn object_store::ObjectStore>,
    first_served: tokio::sync::Mutex<bool>,
    served: Arc<AtomicUsize>,
    failed: Arc<std::sync::atomic::AtomicBool>,
    fail_enabled: Arc<std::sync::atomic::AtomicBool>,
}

impl std::fmt::Display for FailAfterFirstRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "fail-after-first-read")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for FailAfterFirstRead {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        options: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let mut first_served = self.first_served.lock().await;
        if *first_served && self.fail_enabled.load(Ordering::SeqCst) {
            self.failed.store(true, Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "fail-after-first-read",
                source: "injected failure after successful read".into(),
            });
        }
        let result = self.inner.get_opts(location, options).await;
        if result.is_ok() {
            *first_served = true;
            self.served.fetch_add(1, Ordering::SeqCst);
        }
        result
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
    {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
    {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[test]
fn test_a_read_failing_after_progress_fails_distributed_query() {
    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let (table, _) = seed_large_table(Arc::clone(&client), 4, 32).await?;
        let served = Arc::new(AtomicUsize::new(0));
        let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_enabled = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut fault_workers = JoinSet::new();
        let mut urls = Vec::new();
        for _ in 0..WORKER_COUNT {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
            urls.push(format!("http://{}", listener.local_addr()?));
            let runtime = crate::session::build_worker_runtime_env(
                &CoreArgs::default(),
                ExecutionMemoryArgs::default().create_pool(),
            )?;
            runtime.register_object_store(
                &url::Url::parse("file://")?,
                Arc::new(FailAfterFirstRead {
                    inner: Arc::new(object_store::local::LocalFileSystem::new()),
                    first_served: tokio::sync::Mutex::new(false),
                    served: Arc::clone(&served),
                    failed: Arc::clone(&failed),
                    fail_enabled: Arc::clone(&fail_enabled),
                }),
            );
            let worker = crate::distributed::lakesoul_worker(
                &crate::distributed::LakeSoulWorkerOptions {
                    core_args: CoreArgs::default(),
                    memory_pool: ExecutionMemoryArgs::default().create_pool(),
                    memory_monitor: None,
                    admission: Default::default(),
                    status_heartbeat_interval: std::time::Duration::from_secs(1),
                },
            )?
            .with_runtime_env(runtime);
            fault_workers.spawn(async move {
                let _ = tonic::transport::Server::builder()
                    .add_service(worker.into_worker_server())
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                        listener,
                    ))
                    .await;
            });
        }
        let factory = distributed_factory(Arc::clone(&client), urls, false)?;
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;
        expect_query_failure_within(&ctx, &format!("select count(*) from {table}"))
            .await?;
        assert!(
            served.load(Ordering::SeqCst) > 0,
            "a read must succeed first"
        );
        assert!(
            failed.load(Ordering::SeqCst),
            "the injected failure must occur"
        );
        fault_workers.abort_all();
        Ok(())
    });
}

struct RecordingQueryIdBuilder {
    seen: Arc<parking_lot::Mutex<Vec<Option<u64>>>>,
}

#[async_trait::async_trait]
impl datafusion_distributed::WorkerSessionBuilder for RecordingQueryIdBuilder {
    async fn build_session_state(
        &self,
        ctx: datafusion_distributed::WorkerQueryContext,
    ) -> datafusion::common::Result<datafusion::execution::SessionState> {
        self.seen
            .lock()
            .push(crate::distributed::headers::query_id_from_headers(
                &ctx.headers,
            ));
        let mut builder = ctx.builder;
        // Same codecs, in the same order, as the coordinator session: a plan
        // payload names the position of the codec that wrote it, so the
        // worker must resolve every position the coordinator can stamp.
        for codec in crate::distributed::codec::user_codecs() {
            builder = builder.with_distributed_user_codec_arc(codec);
        }
        Ok(builder.build())
    }
}

/// The statement ID of one statement must not leak into the next one's worker
/// tasks, and every worker task must carry its own statement's ID.
///
/// The workers are the point of the test, so it needs `WORKER_COUNT` of them:
/// with fewer workers than the split the planner can make, a stage can collapse
/// to one task, no network boundary survives, and the statement runs on the
/// coordinator without a worker session ever being built.
#[test]
fn test_two_statements_on_one_session_deliver_distinct_ids_to_workers() {
    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let (table, _) = seed_large_table(Arc::clone(&client), 8, 8).await?;
        let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut urls = Vec::new();
        let mut workers = JoinSet::new();
        // A single available worker makes the distributed planner elide every
        // network boundary and run the plan on the coordinator. Start the same
        // worker count as the distributed session so requests actually reach
        // the recording builders.
        for _ in 0..WORKER_COUNT {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
            urls.push(format!("http://{}", listener.local_addr()?));
            let runtime = crate::session::build_worker_runtime_env(
                &CoreArgs::default(),
                ExecutionMemoryArgs::default().create_pool(),
            )?;
            let worker = datafusion_distributed::Worker::from_session_builder(
                RecordingQueryIdBuilder {
                    seen: Arc::clone(&seen),
                },
            )
            .with_runtime_env(runtime)
            .with_version(crate::distributed::DISTRIBUTED_PROTOCOL_VERSION);
            workers.spawn(async move {
                let _ = tonic::transport::Server::builder()
                    .add_service(worker.into_worker_server())
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                        listener,
                    ))
                    .await;
            });
        }
        let factory = distributed_factory(Arc::clone(&client), urls, false)?;
        let context =
            Arc::new(factory.create_session(&LakeSoulSessionOptions::default())?);
        let actor =
            crate::distributed::headers::SessionActor::new("alice", "", "default");

        for query_id in [501_u64, 502] {
            seen.lock().clear();
            let context_for_query = Arc::clone(&context);
            let sql = format!("select count(*) from {table}");
            crate::distributed::headers::with_query_id(
                &context,
                &actor,
                query_id,
                async move { context_for_query.sql(&sql).await?.collect().await },
            )
            .await?;
            let delivered = seen.lock().clone();
            assert!(!delivered.is_empty(), "query {query_id} reached no worker");
            assert!(
                delivered.iter().all(|id| *id == Some(query_id)),
                "worker task headers did not carry {query_id}: {delivered:?}"
            );
        }
        // Poll a labelled statement and cancel it while it is pending. Dropping
        // the future must restore identity-only headers before the next query.
        tokio::select! {
            biased;
            _ = crate::distributed::headers::with_query_id(
                &context,
                &actor,
                503,
                std::future::pending::<()>(),
            ) => panic!("pending statement unexpectedly completed"),
            _ = tokio::task::yield_now() => {}
        }
        seen.lock().clear();
        context
            .sql(&format!("select count(*) from {table}"))
            .await?
            .collect()
            .await?;
        let after_cancel = seen.lock().clone();
        assert!(
            !after_cancel.is_empty(),
            "the query after cancellation reached no worker"
        );
        assert!(
            after_cancel.iter().all(Option::is_none),
            "cancelled statement ID leaked into subsequent worker tasks: {after_cancel:?}"
        );
        workers.abort_all();
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Failure paths
// ---------------------------------------------------------------------------

/// Seeds a table of `files` files with `rows` rows each, one range partition
/// per file.
///
/// Each `execute_upsert` writes one file, so this is the fixture a fault test
/// needs: with far more files than workers, the scan stage is split into far
/// more tasks than there are workers, every registered worker is given some,
/// and one of them failing is what the query must report.
async fn seed_wide_table(
    client: MetaDataClientRef,
    files: usize,
    rows: usize,
) -> Result<String> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_wide_{suffix}");
    create_distributed_table(
        client,
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(t1_schema())
            .with_range_partitions(vec!["part".to_string()])
            .build(),
    )
    .await?;
    let table = crate::lakesoul_table::LakeSoulTable::for_name(&name).await?;
    for file in 0..files {
        // One partition per file: a scan has as many merge work units as it has
        // files, more than the tests that rely on that have workers.
        let parts: Vec<i32> = (0..rows).map(|_| (file % files.max(1)) as i32).collect();
        let values: Vec<i32> = (0..rows).map(|row| (file * rows + row) as i32).collect();
        table
            .execute_upsert(batch(t1_schema(), parts, values))
            .await?;
    }
    Ok(name)
}

/// A worker that cannot build a session for the tasks it is given.
///
/// The counter it keeps is the same self-proof as the dying worker's: the test
/// asserts it was asked for a task, so a query that failed for some other
/// reason cannot pass for the injected failure.
struct FailingSessionBuilder {
    asked: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl datafusion_distributed::WorkerSessionBuilder for FailingSessionBuilder {
    async fn build_session_state(
        &self,
        _ctx: datafusion_distributed::WorkerQueryContext,
    ) -> datafusion::common::Result<datafusion::execution::SessionState> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        Err(datafusion::common::DataFusionError::Execution(
            "this worker cannot serve tasks".to_string(),
        ))
    }
}

/// Replaces one worker of the set with a worker that fails every task.
///
/// The failing worker's URL is the last one; the others expose their
/// observability service, so a test can check that the query's tasks are
/// drained from the healthy workers after the failure.
async fn spawn_workers_with_one_failing() -> (Vec<String>, JoinSet<()>, Arc<AtomicUsize>)
{
    let (mut urls, mut workers) = spawn_observable_workers(2).await;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    urls.push(format!(
        "http://127.0.0.1:{}",
        listener.local_addr().unwrap().port()
    ));
    let asked = Arc::new(AtomicUsize::new(0));
    let worker = Worker::from_session_builder(FailingSessionBuilder {
        asked: Arc::clone(&asked),
    })
    // The runtime and version a real worker advertises, or discovery keeps it
    // out of the set and the query never reaches it.
    .with_runtime_env(
        crate::session::build_worker_runtime_env(
            &CoreArgs::default(),
            ExecutionMemoryArgs::default().create_pool(),
        )
        .unwrap(),
    )
    .with_version(crate::distributed::DISTRIBUTED_PROTOCOL_VERSION);
    workers.spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(worker.into_worker_server())
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (urls, workers, asked)
}

/// A worker that cannot serve a task fails the query, and the query does not
/// hang: the plan's design point is that a worker failure fails the query, with
/// no retry on the machines that are left.
///
/// The table is deliberately much wider than the worker set: the scan stage is
/// then split into far more tasks than there are workers, so the one that
/// cannot serve is certain to be given some, instead of hoping that assignment
/// happens to pick it.
#[test]
fn test_a_worker_that_cannot_serve_fails_the_query() {
    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let wide = seed_wide_table(Arc::clone(&client), 32, 32).await?;
        let (urls, mut workers, asked) = spawn_workers_with_one_failing().await;
        let mut observers = connect_observers(&urls[..urls.len() - 1]).await?;
        let factory = distributed_factory(Arc::clone(&client), urls, false)?;
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;

        expect_query_failure_within(&ctx, &format!("select count(*) from {wide}"))
            .await?;
        assert!(
            asked.load(Ordering::SeqCst) > 0,
            "the worker that cannot serve has to be given a task for this test to \
             be about its failure, asked {}",
            asked.load(Ordering::SeqCst)
        );
        // The healthy workers must drain the query's initialized tasks. The
        // worker that fails at session build never initialized its task, and
        // a late `ExecuteTask` can leave an empty cache entry on any worker —
        // the mechanism the cancellation test
        // (`test_dropping_a_running_distributed_stream_stops_the_workers`)
        // documents: such an entry holds no plan and no running execution,
        // and is what the TTL is for.
        for (index, observer) in observers.iter_mut().enumerate() {
            wait_until_no_initialized_tasks(observer, &format!("healthy worker {index}"))
                .await?;
        }

        workers.abort_all();
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Remote merge-on-read correctness
// ---------------------------------------------------------------------------

/// `(part, id, score, op)` — the CDC shape of `create_cdc_table` plus a range
/// partition, so queries over the whole table distribute as a union of merge
/// work units.
fn partitioned_cdc_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("part", DataType::Int32, false),
        Field::new("id", DataType::Int32, false),
        Field::new("score", DataType::Int32, false),
        Field::new("op", DataType::Utf8, true),
    ]))
}

fn partitioned_cdc_batch(
    schema: &SchemaRef,
    parts: &[i32],
    ids: &[i32],
    scores: &[i32],
    ops: &[&str],
) -> RecordBatch {
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int32Array::from(parts.to_vec())) as ArrayRef,
            Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef,
            Arc::new(Int32Array::from(scores.to_vec())) as ArrayRef,
            Arc::new(StringArray::from(ops.to_vec())) as ArrayRef,
        ],
    )
    .unwrap()
}

/// Remote merge-on-read of a CDC table whose rows live in several range
/// partitions, driven by non-key filters and value-focused projections.
///
/// `create_cdc_table` has no range partition, so a query over it merges
/// through the bucket work units of its one implicit partition; this fixture
/// adds three populated range partitions, so the CDC merge runs as a
/// distributed union of merge tasks on the workers. The non-key
/// filter `score >= 10` is deliberately not a primary-key or range-partition
/// predicate, so the table provider classifies it `Unsupported`: DataFusion
/// evaluates it in a filter above the scan and never hands it to the merge.
/// This query would resurrect stale versions if the classification ever
/// changed and value predicates were pushed below the merge — applied per
/// file, such a predicate keeps a stale insert whose old value satisfies it
/// and drops the file whose newer value does not.
///
/// Per key of the fixture:
/// - key 1: inserted with a satisfying value, updated to a non-satisfying
///   one — the update must win and its old value must not survive the filter;
/// - key 2: deleted with a tombstone whose value differs from the row it
///   deletes — the delete must win;
/// - key 3: deleted, then reinserted with a new value — the reinsert wins;
/// - key 4: never touched, keeps the filtered result non-empty.
///
/// Most queries project `score` or aggregates only; the full-projection query
/// pins the exact surviving rows. The merge's hidden required columns
/// (primary key, CDC change column) must neither leak into the results nor
/// vanish in the distributed plan: dropping them would fail the worker-side
/// merge and surface as wrong results.
#[test]
fn test_remote_cdc_merge_with_non_key_filter() {
    run_distributed_test(test_remote_cdc_merge_with_non_key_filter_inner());
}

/// One upsert call of the partitioned CDC fixture: partition values, keys,
/// scores, change ops.
type CdcWrite<'a> = (&'a [i32], &'a [i32], &'a [i32], &'a [&'a str]);

async fn test_remote_cdc_merge_with_non_key_filter_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let table = format!("distributed_cdc_part_{suffix}");
    create_cdc_table_with_range_partitions(
        client.clone(),
        &table,
        PhysicalFormat::Parquet,
        &["part"],
    )
    .await?;
    let lakehouse = crate::lakesoul_table::LakeSoulTable::for_name(&table).await?;
    let schema = partitioned_cdc_schema();
    let writes: [CdcWrite; 5] = [
        (
            &[0, 1, 2, 0],
            &[1, 2, 3, 4],
            &[10, 20, 30, 40],
            &["insert", "insert", "insert", "insert"],
        ),
        (&[0], &[1], &[5], &["insert"]),
        (&[1], &[2], &[99], &["delete"]),
        (&[2], &[3], &[30], &["delete"]),
        (&[2], &[3], &[31], &["insert"]),
    ];
    for (parts, ids, scores, ops) in writes {
        lakehouse
            .execute_upsert(partitioned_cdc_batch(&schema, parts, ids, scores, ops))
            .await?;
    }

    let (worker_urls, receipts, mut workers) =
        spawn_workers_with_task_recording(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;

    #[rustfmt::skip]
    let queries: [(String, Vec<&str>, bool); 4] = [
        // Full projection in a total order: the update of key 1 wins (no
        // resurrection of score 10 through the stale insert's file), key 2
        // is gone, key 3 carries the reinserted value.
        (
            format!("SELECT part, id, score FROM {table} ORDER BY part, id"),
            vec![
                "+------+----+-------+",
                "| part | id | score |",
                "+------+----+-------+",
                "| 0    | 1  | 5     |",
                "| 0    | 4  | 40    |",
                "| 2    | 3  | 31    |",
                "+------+----+-------+",
            ],
            true,
        ),
        (
            // A stale or resurrected version (10, 20, 30) would appear here.
            format!("SELECT score FROM {table} WHERE score >= 10 ORDER BY score"),
            vec![
                "+-------+",
                "| score |",
                "+-------+",
                "| 31    |",
                "| 40    |",
                "+-------+",
            ],
            true,
        ),
        (
            format!("SELECT count(*) AS c, sum(score) AS s FROM {table}"),
            vec![
                "+---+----+",
                "| c | s  |",
                "+---+----+",
                "| 3 | 76 |",
                "+---+----+",
            ],
            false,
        ),
        (
            format!("SELECT count(*) AS c FROM {table} WHERE score >= 10"),
            vec!["+---+", "| c |", "+---+", "| 2 |", "+---+"],
            false,
        ),
    ];
    for (sql, expected, ordered) in &queries {
        assert_query_runs_on_workers(&distributed, &receipts, sql, expected, *ordered)
            .await?;
    }

    // Three populated partitions packed one merge per worker: every merge
    // holds whole bucket work units, and none of them may be split across
    // tasks.
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    assert_merge_units_pinned(&ctx, &queries[0].0, 3).await?;

    workers.abort_all();
    Ok(())
}

/// `part, k1, k2, v` — composite primary key `(k1, k2)`, range partitioned by
/// `part`, four hash buckets.
fn bucket_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("part", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
        Field::new("v", DataType::Int32, false),
    ]))
}

fn bucket_batch(rows: &[(i32, i32, i32, i32)]) -> RecordBatch {
    let mut parts = Vec::new();
    let mut k1s = Vec::new();
    let mut k2s = Vec::new();
    let mut values = Vec::new();
    for &(part, k1, k2, v) in rows {
        parts.push(part);
        k1s.push(k1);
        k2s.push(k2);
        values.push(v);
    }
    RecordBatch::try_new(
        bucket_schema(),
        vec![
            Arc::new(Int32Array::from(parts)) as ArrayRef,
            Arc::new(Int32Array::from(k1s)) as ArrayRef,
            Arc::new(Int32Array::from(k2s)) as ArrayRef,
            Arc::new(Int32Array::from(values)) as ArrayRef,
        ],
    )
    .unwrap()
}

/// Creates the four-bucket composite-key table and writes three keys into
/// every range partition, updating one of them three times — once per file —
/// so the latest file decides.
///
/// Three keys per partition make the fixture's multi-bucket layout a
/// reliable property rather than a coincidence: a partition falls into a
/// single bucket only if all three keys hash alike, so the scan of this
/// table has more bucket work units than range partitions.
async fn seed_bucketed_table(client: MetaDataClientRef) -> Result<String> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_bucketed_{suffix}");
    create_distributed_table(
        client.clone(),
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(bucket_schema())
            .with_primary_keys(vec!["k1".to_string(), "k2".to_string()])
            .with_range_partitions(vec!["part".to_string()])
            .with_hash_bucket_num("4")
            .build(),
    )
    .await?;
    let table = crate::lakesoul_table::LakeSoulTable::for_name(&name).await?;
    table
        .execute_upsert(bucket_batch(&[
            (0, 1, 0, 10),
            (1, 2, 0, 11),
            (2, 3, 0, 12),
            (0, 1, 1, 1),
            (1, 2, 1, 2),
            (2, 3, 1, 3),
            (0, 1, 2, 1),
            (1, 2, 2, 2),
            (2, 3, 2, 3),
        ]))
        .await?;
    table
        .execute_upsert(bucket_batch(&[(0, 1, 0, 20), (1, 2, 0, 21), (2, 3, 0, 22)]))
        .await?;
    table
        .execute_upsert(bucket_batch(&[(0, 1, 0, 30), (1, 2, 0, 31), (2, 3, 0, 32)]))
        .await?;
    Ok(name)
}

/// Several hash buckets behind a composite primary key, merged on the workers.
///
/// The same composite key `(k1, k2)` is updated across three files; its
/// bucket-local merge must emit only the latest version, without duplicates,
/// and every merge child remains a single stream sorted by the complete
/// composite PK.
///
/// The scan packs every (range partition, bucket) work unit whole into a merge
/// and deals the units round-robin over `min(units, workers)` merges, one per
/// task of the scan's stage. This fixture therefore runs with five workers,
/// where the ranges' bucket units spread over the workers' merge tasks instead
/// of one merge per range, and with two workers, where the units are packed
/// into one merge per worker and each merge runs them on up to
/// `target_partitions` local lanes without increasing its task count. The
/// worker task receipts prove the merges really ran on that many workers; the
/// exact results prove the split kept every unit's latest version.
#[test]
fn test_multi_bucket_composite_pk_merge_on_workers() {
    run_distributed_test(test_multi_bucket_composite_pk_merge_on_workers_inner());
}

async fn test_multi_bucket_composite_pk_merge_on_workers_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let name = seed_bucketed_table(client.clone()).await?;
    let single_node = single_node_factory(client.clone())?;

    // Which buckets the fixture's keys hash into is the writer's business, so
    // the packing assertions take the scan's unit count as data. The fixture
    // is what must guarantee more units than range partitions.
    let unit_counts = bucket_units_per_partition(client.clone(), &name).await?;
    assert_eq!(unit_counts.len(), 3, "one range partition per part value");
    let total_units: usize = unit_counts.iter().sum();
    assert!(
        total_units > unit_counts.len(),
        "the fixture must populate more bucket work units than range \
         partitions: {unit_counts:?}"
    );

    let queries: Vec<(String, Vec<&str>, bool)> = vec![
        // A stale version (10+p, 20+p) or a duplicated key would corrupt this
        // exact sequence.
        (
            format!("SELECT part, k1, k2, v FROM {name} ORDER BY part, k1, k2"),
            vec![
                "+------+----+----+----+",
                "| part | k1 | k2 | v  |",
                "+------+----+----+----+",
                "| 0    | 1  | 0  | 30 |",
                "| 0    | 1  | 1  | 1  |",
                "| 0    | 1  | 2  | 1  |",
                "| 1    | 2  | 0  | 31 |",
                "| 1    | 2  | 1  | 2  |",
                "| 1    | 2  | 2  | 2  |",
                "| 2    | 3  | 0  | 32 |",
                "| 2    | 3  | 1  | 3  |",
                "| 2    | 3  | 2  | 3  |",
                "+------+----+----+----+",
            ],
            true,
        ),
        (
            format!(
                "SELECT count(*) AS c, count(DISTINCT k1) AS d, sum(v) AS s FROM {name}"
            ),
            vec![
                "+---+---+-----+",
                "| c | d | s   |",
                "+---+---+-----+",
                "| 9 | 3 | 105 |",
                "+---+---+-----+",
            ],
            false,
        ),
        // A non-key filter whose stale versions (10+p, 20+p) also satisfy it.
        (
            format!("SELECT v FROM {name} WHERE v > 2 ORDER BY v"),
            vec![
                "+----+", "| v  |", "+----+", "| 3  |", "| 3  |", "| 30 |", "| 31 |",
                "| 32 |", "+----+",
            ],
            true,
        ),
    ];

    // Five workers: the bucket units spread over as many merge tasks as the
    // workers allow, so more units than range partitions means more worker
    // tasks than the three ranges would give on their own.
    {
        let (worker_urls, receipts, mut workers) =
            spawn_workers_with_task_recording(5).await;
        let distributed =
            distributed_factory_with(client.clone(), worker_urls, 6, false)?;
        let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
        let merges =
            assert_bucket_packing(&ctx, &queries[0].0, &["k1", "k2"], total_units, 5, 6)
                .await?;
        assert!(
            merges > unit_counts.len(),
            "the bucket units must spread over more merge tasks ({merges}) \
             than range partitions ({}), so the ranges' buckets run on \
             separate workers",
            unit_counts.len()
        );
        for (index, (sql, expected, ordered)) in queries.iter().enumerate() {
            if index == 0 {
                // The merge tasks must land on a worker each: the coordinator
                // cannot absorb this shape on its own.
                let batches =
                    collect_on_workers(&distributed, &receipts, sql, merges).await?;
                assert_batches_eq_ordered(sql, expected, &batches);
            } else {
                assert_query_runs_on_workers(
                    &distributed,
                    &receipts,
                    sql,
                    expected,
                    *ordered,
                )
                .await?;
            }
        }
        workers.abort_all();
    }

    // Two workers for more bucket units than workers: one merge per worker,
    // each holding several units on up to two lanes.
    {
        let (worker_urls, receipts, mut workers) =
            spawn_workers_with_task_recording(2).await;
        let distributed =
            distributed_factory_with(client.clone(), worker_urls, 2, false)?;
        let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
        let merges =
            assert_bucket_packing(&ctx, &queries[0].0, &["k1", "k2"], total_units, 2, 2)
                .await?;
        assert_eq!(merges, 2, "one merge per worker");
        assert!(
            total_units > merges,
            "the fixture must hold more bucket units ({total_units}) than \
             workers ({merges})"
        );
        for (index, (sql, expected, ordered)) in queries.iter().enumerate() {
            if index == 0 {
                // Both workers must be busy: one merge task each.
                let batches =
                    collect_on_workers(&distributed, &receipts, sql, merges).await?;
                assert_batches_eq_ordered(sql, expected, &batches);
            } else {
                let pair = (sql.clone(), expected.clone());
                if *ordered {
                    assert_matches_single_node_ordered(
                        &distributed,
                        &single_node,
                        &[pair],
                    )
                    .await?;
                } else {
                    assert_matches_single_node(&distributed, &single_node, &[pair])
                        .await?;
                }
            }
        }
        workers.abort_all();
    }

    Ok(())
}

/// Keys of the single-partition bucket fixtures: `id` in `0..BUCKET_ONLY_KEYS`,
/// written twice, `v = id` and then `v = 1000 + id`.
const BUCKET_ONLY_KEYS: i32 = 32;

/// Creates a four-bucket primary-key table over `shape_schema()` and writes
/// every key twice, so each populated bucket holds two versions of the same
/// keys. With `range_partitioned` the rows sit in the one populated range
/// partition `part = 0`; without it they share the table's implicit partition,
/// so the table has no range columns at all.
async fn seed_single_partition_buckets(
    client: MetaDataClientRef,
    name: String,
    range_partitioned: bool,
) -> Result<String> {
    let config = LakeSoulIOConfigBuilder::new()
        .with_schema(shape_schema())
        .with_primary_keys(vec!["id".to_string()])
        .with_hash_bucket_num("4");
    let config = if range_partitioned {
        config.with_range_partitions(vec!["part".to_string()])
    } else {
        config
    };
    create_distributed_table(client, &name, config.build()).await?;
    for base in [0, 1000] {
        let rows: Vec<(i32, i32, i32)> =
            (0..BUCKET_ONLY_KEYS).map(|id| (0, id, base + id)).collect();
        upsert_shape_rows(&name, rows).await?;
    }
    Ok(name)
}

/// A single partition holding several hash buckets — one populated range
/// partition, and a table without range columns — spread over the workers.
///
/// The scan packs every (range partition, bucket) work unit into a merge and
/// deals the units over `min(units, workers)` merges, one per task of the
/// scan's stage. For these shapes that is what stands between the workers and
/// the whole table: a single populated partition has one range but several
/// buckets, so it must run on several workers instead of staying on the
/// coordinator as one merge of one range would.
///
/// Both shapes are checked twice: with more workers (5) than bucket units,
/// where every unit is its own merge task on its own worker, and with fewer
/// workers (2) than units, where the units are packed into one merge per
/// worker and each merge runs them on up to `target_partitions` local lanes.
/// Every query must return exactly the latest version of every key — no stale
/// `v = id` resurfacing from the file a bucket's newest version is in, no
/// key lost — plus the exact aggregates a single-node session computes.
#[test]
fn test_single_partition_bucket_units_run_on_workers() {
    run_distributed_test(test_single_partition_bucket_units_run_on_workers_inner());
}

async fn test_single_partition_bucket_units_run_on_workers_inner() -> Result<()> {
    // Local lane budget of the scan's merges when workers are the limit.
    const LANES: usize = 4;
    const AGGREGATE: [&str; 5] = [
        "+----+-------+------+------+",
        "| c  | s     | lo   | hi   |",
        "+----+-------+------+------+",
        "| 32 | 32496 | 1000 | 1031 |",
        "+----+-------+------+------+",
    ];

    let client = Arc::new(MetaDataClient::from_env().await?);
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let ranged = seed_single_partition_buckets(
        client.clone(),
        format!("distributed_bucket_one_range_{suffix}"),
        true,
    )
    .await?;
    let flat = seed_single_partition_buckets(
        client.clone(),
        format!("distributed_bucket_no_range_{suffix}"),
        false,
    )
    .await?;
    let single_node = single_node_factory(client.clone())?;

    // The second write's value of every key; the first write's `v = id` must
    // never surface.
    let expected_rows: Vec<(i32, i32, i32)> =
        (0..BUCKET_ONLY_KEYS).map(|id| (0, id, 1000 + id)).collect();

    for (table, shape) in [
        (&ranged, "one populated range partition"),
        (&flat, "no range columns"),
    ] {
        let unit_counts = bucket_units_per_partition(client.clone(), table).await?;
        assert_eq!(
            unit_counts.len(),
            1,
            "{shape}: {table} must have exactly one partition: {unit_counts:?}"
        );
        let units: usize = unit_counts.iter().sum();
        assert!(
            units >= 3,
            "{shape}: the fixture must populate several buckets of its one \
             partition, got {units}"
        );

        let rows_sql = format!("SELECT part, id, v FROM {table} ORDER BY id");
        let aggregate_sql = format!(
            "SELECT count(*) AS c, sum(v) AS s, min(v) AS lo, max(v) AS hi \
             FROM {table}"
        );

        // Fewer bucket units than workers: one merge task per unit, each on
        // its own worker, so the whole table is read by that many workers at
        // once.
        {
            let (worker_urls, receipts, mut workers) =
                spawn_workers_with_task_recording(5).await;
            let distributed =
                distributed_factory_with(client.clone(), worker_urls, LANES, false)?;
            let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
            let merges =
                assert_bucket_packing(&ctx, &rows_sql, &["id"], units, 5, LANES).await?;
            assert_eq!(merges, units, "{shape}: one merge per bucket unit");

            let batches =
                collect_on_workers(&distributed, &receipts, &rows_sql, merges).await?;
            assert_eq!(shape_rows(&batches), expected_rows, "{shape}: {rows_sql}");
            let batches =
                collect_on_workers(&distributed, &receipts, &aggregate_sql, 1).await?;
            assert_batches_eq(&aggregate_sql, &AGGREGATE, &batches);
            workers.abort_all();
        }

        // More bucket units than workers: one merge per worker, each packing
        // several units on up to `LANES` local lanes, and both workers busy.
        {
            let (worker_urls, receipts, mut workers) =
                spawn_workers_with_task_recording(2).await;
            let distributed =
                distributed_factory_with(client.clone(), worker_urls, 2, false)?;
            let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
            let merges =
                assert_bucket_packing(&ctx, &rows_sql, &["id"], units, 2, 2).await?;
            assert_eq!(merges, 2, "{shape}: one merge per worker");
            assert!(
                units > merges,
                "{shape}: the fixture must hold more bucket units ({units}) \
                 than workers ({merges})"
            );

            let batches =
                collect_on_workers(&distributed, &receipts, &rows_sql, merges).await?;
            assert_eq!(shape_rows(&batches), expected_rows, "{shape}: {rows_sql}");
            let batches =
                collect_on_workers(&distributed, &receipts, &aggregate_sql, 1).await?;
            assert_batches_eq(&aggregate_sql, &AGGREGATE, &batches);
            workers.abort_all();
        }

        // The single-node session returns the same rows: the split changes
        // where the merge runs, not what it returns.
        let local = single_node.create_session(&LakeSoulSessionOptions::default())?;
        let batches =
            collect_within_timeout(&local, &rows_sql, EXECUTION_TIMEOUT).await?;
        assert_eq!(
            shape_rows(&batches),
            expected_rows,
            "{shape}: {rows_sql} (single-node)"
        );
    }

    Ok(())
}

/// Records, on one worker, the files of every merge-on-read scan in the plans
/// it is handed. A worker plan is already specialized to its task, so these
/// are exactly the units the worker merges.
struct MergeFileRecordingSessionBuilder {
    files: Arc<parking_lot::Mutex<BTreeSet<String>>>,
}

#[async_trait::async_trait]
impl datafusion_distributed::WorkerSessionBuilder for MergeFileRecordingSessionBuilder {
    async fn build_session_state(
        &self,
        ctx: datafusion_distributed::WorkerQueryContext,
    ) -> datafusion::common::Result<datafusion::execution::SessionState> {
        let mut builder = ctx.builder;
        for codec in crate::distributed::codec::user_codecs() {
            builder = builder.with_distributed_user_codec_arc(codec);
        }
        let files = Arc::clone(&self.files);
        builder = builder.with_distributed_worker_plan_rewrite_handler(
            move |ev: datafusion_distributed::WorkerPlanRewriteEvent<'_>| {
                ev.plan.apply(|node| {
                    if let Some(scan) = node.downcast_ref::<LakeSoulScanExec>()
                        && scan.is_merge_on_read()
                    {
                        let mut files = files.lock();
                        for unit in scan.work_units() {
                            files.extend(unit.files.iter().map(|file| file.path.clone()));
                        }
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
                Ok(datafusion_distributed::WorkerPlanRewriteEventResponse::new(
                    ev.plan,
                ))
            },
        );
        Ok(builder.build())
    }
}

/// Starts `workers` workers that record the merge-on-read files they run.
async fn spawn_workers_recording_merge_files(
    workers: usize,
) -> (
    Vec<String>,
    Vec<Arc<parking_lot::Mutex<BTreeSet<String>>>>,
    JoinSet<()>,
) {
    let mut urls = Vec::new();
    let mut seen = Vec::new();
    let mut join_set = JoinSet::new();
    for _ in 0..workers {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        urls.push(format!(
            "http://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        ));
        let files = Arc::new(parking_lot::Mutex::new(BTreeSet::new()));
        let worker = Worker::from_session_builder(MergeFileRecordingSessionBuilder {
            files: Arc::clone(&files),
        })
        .with_runtime_env(
            crate::session::build_worker_runtime_env(
                &CoreArgs::default(),
                ExecutionMemoryArgs::default().create_pool(),
            )
            .unwrap(),
        )
        .with_version(crate::distributed::DISTRIBUTED_PROTOCOL_VERSION);
        join_set.spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(worker.into_worker_server())
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        seen.push(files);
    }
    (urls, seen, join_set)
}

/// With cache locality on, a merge-on-read bucket is merged on the same
/// worker every time the table is read, so the worker's disk cache keeps
/// serving it: the scan packs each worker's preferred units into one merge,
/// and routing sends that merge's task back to the same worker.
///
/// Five reads on three workers: every file must be merged by the same worker
/// each time, the merges must use more than one worker, and every read must
/// return the latest version of every key. Random routing would keep all
/// five reads on the same workers about once in a hundred runs.
#[test]
fn test_merge_on_read_locality_keeps_buckets_on_their_workers() {
    run_distributed_test(
        test_merge_on_read_locality_keeps_buckets_on_their_workers_inner(),
    );
}

async fn test_merge_on_read_locality_keeps_buckets_on_their_workers_inner() -> Result<()>
{
    const WORKERS: usize = 3;
    const READS: usize = 5;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let table = seed_single_partition_buckets(
        client.clone(),
        format!("distributed_locality_buckets_{suffix}"),
        true,
    )
    .await?;
    let (worker_urls, seen, mut workers) =
        spawn_workers_recording_merge_files(WORKERS).await;
    let distributed = LakeSoulSessionFactory::new(client.clone(), &CoreArgs::default())?
        .with_distributed(DistributedOptions {
            discovery: WorkerDiscovery::Static(worker_urls),
            fallback_to_local: false,
            target_partitions: 2,
            bytes_per_partition: Some(1),
            max_tasks_per_stage: 0,
            max_tasks_per_query: 0,
            locality: Some(LocalityOptions::default()),
        });
    let rows_sql = format!("SELECT part, id, v FROM {table} ORDER BY id");
    let expected_rows: Vec<(i32, i32, i32)> =
        (0..BUCKET_ONLY_KEYS).map(|id| (0, id, 1000 + id)).collect();

    let mut first: Option<BTreeMap<String, usize>> = None;
    for read in 0..READS {
        for files in &seen {
            files.lock().clear();
        }
        let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
        let batches = collect_within_timeout(&ctx, &rows_sql, EXECUTION_TIMEOUT).await?;
        assert_eq!(
            shape_rows(&batches),
            expected_rows,
            "read {read}: {rows_sql}"
        );

        let mut owners: BTreeMap<String, usize> = BTreeMap::new();
        for (worker, files) in seen.iter().enumerate() {
            for file in files.lock().iter() {
                if let Some(other) = owners.insert(file.clone(), worker) {
                    panic!("read {read}: {file} merged on workers {other} and {worker}");
                }
            }
        }
        let busy: BTreeSet<usize> = owners.values().copied().collect();
        assert!(
            busy.len() >= 2,
            "read {read}: merges must use several workers, got {owners:?}"
        );
        match &first {
            None => first = Some(owners),
            Some(first) => assert_eq!(
                first, &owners,
                "read {read}: every bucket must stay on the worker that merged it first"
            ),
        }
    }

    workers.abort_all();
    Ok(())
}

/// Many range partitions over fewer workers: the scan packs their bucket work
/// units into one merge per worker task, each with `target_partitions` lanes,
/// runs them on the workers, and returns what a single-node session returns —
/// every range's latest versions (overlapping upserts plus a partial update)
/// once.
#[test]
fn test_many_ranges_pack_one_merge_per_worker_task() {
    run_distributed_test(test_many_ranges_pack_one_merge_per_worker_task_inner());
}

async fn test_many_ranges_pack_one_merge_per_worker_task_inner() -> Result<()> {
    use crate::tests::merge_scheduling_tests::{
        expected_groups, grouped_result, seed_ranges,
    };
    const RANGES: i32 = 7;
    const TARGET_PARTITIONS: usize = 2;

    let client = Arc::new(MetaDataClient::from_env().await?);
    let table = seed_ranges(client.clone(), RANGES).await?;
    let single_node = single_node_factory(client.clone())?
        .create_session(&LakeSoulSessionOptions::default())?;
    assert_eq!(
        grouped_result(&single_node, &table).await?,
        expected_groups(RANGES)
    );

    let (worker_urls, receipts, mut workers) =
        spawn_workers_with_task_recording(WORKER_COUNT).await;
    let distributed =
        distributed_factory_with(client.clone(), worker_urls, TARGET_PARTITIONS, false)?;
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    let sql = format!("SELECT * FROM {table}");
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    assert!(
        plan.is::<DistributedExec>(),
        "the scan must be distributed:\n{}",
        display_plan_ascii(plan.as_ref(), false)
    );
    let (units, lanes) =
        assert_merge_lane_layout(&plan, WORKER_COUNT, TARGET_PARTITIONS, &sql);
    assert_eq!(
        units,
        RANGES as usize * 2,
        "every bucket unit of every range"
    );
    assert_eq!(lanes, WORKER_COUNT * TARGET_PARTITIONS);
    assert_merge_inputs_are_sorted_streams(&plan, &["id"], &sql);

    let before = recorded_tasks(&receipts);
    assert_eq!(grouped_result(&ctx, &table).await?, expected_groups(RANGES));
    assert!(
        recorded_tasks(&receipts) > before,
        "the packed merges must run on the workers"
    );
    assert_merge_units_pinned(&ctx, &sql, WORKER_COUNT).await?;
    workers.abort_all();
    Ok(())
}

/// Upserts `(part, id, v)` rows into a table with `shape_schema()`.
async fn upsert_shape_rows(table: &str, rows: Vec<(i32, i32, i32)>) -> Result<()> {
    let mut parts = Vec::new();
    let mut ids = Vec::new();
    let mut values = Vec::new();
    for (part, id, v) in rows {
        parts.push(part);
        ids.push(id);
        values.push(v);
    }
    crate::lakesoul_table::LakeSoulTable::for_name(table)
        .await?
        .execute_upsert(
            RecordBatch::try_new(
                shape_schema(),
                vec![
                    Arc::new(Int32Array::from(parts)) as ArrayRef,
                    Arc::new(Int32Array::from(ids)) as ArrayRef,
                    Arc::new(Int32Array::from(values)) as ArrayRef,
                ],
            )
            .unwrap(),
        )
        .await
}

/// `(part, id, v)`: the top values concentrate in partition 2, `v` repeats
/// across partitions with `id` as the final tie-breaker, and the superseded
/// versions (50 for key 1, 500 for key 21) are values that must not appear —
/// 50 stays live only for the never-updated key 11.
async fn seed_topk_table(client: MetaDataClientRef) -> Result<String> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_topk_{suffix}");
    create_distributed_table(
        client.clone(),
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(shape_schema())
            .with_primary_keys(vec!["id".to_string()])
            .with_range_partitions(vec!["part".to_string()])
            .build(),
    )
    .await?;
    upsert_shape_rows(&name, vec![(0, 1, 50), (1, 11, 50), (2, 21, 500)]).await?;
    upsert_shape_rows(
        &name,
        vec![
            (0, 1, 5),
            (0, 2, 5),
            (0, 3, 7),
            (1, 12, 8),
            (1, 13, 9),
            (2, 21, 900),
            (2, 22, 900),
            (2, 23, 901),
        ],
    )
    .await?;
    Ok(name)
}

/// Ordered Top-K, `LIMIT` and `OFFSET` over a plan whose scan is a union of
/// three merge work units, compared in output order.
///
/// The shared `assert_batches_eq` sorts result rows before comparing, so the
/// module's other `ORDER BY` queries cannot catch a wrong global order. This
/// fixture makes the order observable: the top values concentrate in one
/// partition, `v` repeats across partitions so the `ORDER BY` needs the
/// primary key as the final tie-breaker (the ties are cut mid-sequence by
/// `LIMIT`/`OFFSET`), and the stale value 500 must not appear at all.
///
/// The order of the merge work units' output is not pinned — the union
/// concatenates them in whatever order its tasks finish — which is exactly
/// what the global sort at the coordinator must normalize.
#[test]
fn test_remote_topk_limit_offset_keeps_output_order() {
    run_distributed_test(test_remote_topk_limit_offset_keeps_output_order_inner());
}

async fn test_remote_topk_limit_offset_keeps_output_order_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let name = seed_topk_table(client.clone()).await?;

    let (worker_urls, receipts, mut workers) =
        spawn_workers_with_task_recording(WORKER_COUNT).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;

    #[rustfmt::skip]
    let queries: [(String, Vec<&str>, bool); 3] = [
        (
            format!("SELECT id, v FROM {name} ORDER BY v DESC, id ASC LIMIT 5"),
            vec![
                "+----+-----+",
                "| id | v   |",
                "+----+-----+",
                "| 23 | 901 |",
                "| 21 | 900 |",
                "| 22 | 900 |",
                "| 11 | 50  |",
                "| 13 | 9   |",
                "+----+-----+",
            ],
            true,
        ),
        (
            format!(
                "SELECT id, v FROM {name} ORDER BY v DESC, id ASC LIMIT 5 OFFSET 2"
            ),
            vec![
                "+----+-----+",
                "| id | v   |",
                "+----+-----+",
                "| 22 | 900 |",
                "| 11 | 50  |",
                "| 13 | 9   |",
                "| 12 | 8   |",
                "| 3  | 7   |",
                "+----+-----+",
            ],
            true,
        ),
        (
            format!("SELECT id, v FROM {name} ORDER BY v ASC, id ASC LIMIT 4"),
            vec![
                "+----+---+",
                "| id | v |",
                "+----+---+",
                "| 1  | 5 |",
                "| 2  | 5 |",
                "| 3  | 7 |",
                "| 12 | 8 |",
                "+----+---+",
            ],
            true,
        ),
    ];
    for (sql, expected, ordered) in &queries {
        assert_query_runs_on_workers(&distributed, &receipts, sql, expected, *ordered)
            .await?;
    }

    // Three merge work units feed the sort; none may be split across tasks.
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;
    for (sql, _, _) in &queries {
        assert_merge_units_pinned(&ctx, sql, 3).await?;
    }

    workers.abort_all();
    Ok(())
}

/// Upserts one version of a `(part, id, v)` primary-key table with
/// `partitions` range partitions, one key per partition: the whole table is
/// one version. Many partitions keep a streaming merge query running for a
/// while after its first batch, so a commit can be ordered against it
/// deterministically.
async fn seed_snapshot_table(
    client: MetaDataClientRef,
    partitions: usize,
) -> Result<String> {
    let suffix = TABLE_SUFFIX.fetch_add(1, Ordering::SeqCst);
    let name = format!("distributed_snapshot_{suffix}");
    create_distributed_table(
        client.clone(),
        &name,
        LakeSoulIOConfigBuilder::new()
            .with_schema(shape_schema())
            .with_primary_keys(vec!["id".to_string()])
            .with_range_partitions(vec!["part".to_string()])
            .build(),
    )
    .await?;
    upsert_shape_rows(&name, snapshot_rows(100, partitions)).await?;
    Ok(name)
}

/// The expected rows of one snapshot version: `(p, p, version + p)`.
fn snapshot_rows(version: i32, partitions: usize) -> Vec<(i32, i32, i32)> {
    (0..partitions)
        .map(|p| (p as i32, p as i32, version + p as i32))
        .collect()
}

/// Rows of `(part, id, v)` batches as triplets, in stream order.
fn shape_rows(batches: &[RecordBatch]) -> Vec<(i32, i32, i32)> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                let column = |index: usize| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("shape columns are int32")
                        .value(row)
                };
                (column(0), column(1), column(2))
            })
        })
        .collect()
}

/// A distributed query keeps the file set it captured at planning time,
/// whatever commits land while it runs.
///
/// The overlaps are deterministic — no sleeps, no loop-timing luck:
///
/// - barrier 1: the physical plan is created, *then* a new version commits,
///   *then* the captured plan executes — it must merge the captured files
///   only, never the committed one;
/// - barrier 2: the plan executes on gated workers, whose first file read
///   blocks until the test says so — the gate's arrival counters show every
///   worker's read is parked mid-flight, not merely dispatched — then another
///   version commits, and only then is the gate opened and the same stream
///   read to the end — still exactly the previously committed version.
///
/// `execute_upsert` commits one version of the whole table, so each barrier's
/// expectation is exactly that version's file set: its rows, no duplicate
/// keys, no stale values, no lost rows. Consistency is per committed version;
/// a single cross-partition upsert is one version, not an atomic write
/// observed partway through.
#[test]
fn test_a_query_keeps_the_file_set_it_captured() {
    run_distributed_test(test_a_query_keeps_the_file_set_it_captured_inner());
}

async fn test_a_query_keeps_the_file_set_it_captured_inner() -> Result<()> {
    // 64 merge work units over 3 workers: every worker holds several tasks,
    // and a running query has work left after any first batch.
    const PARTITIONS: usize = 64;
    let client = Arc::new(MetaDataClient::from_env().await?);
    let name = seed_snapshot_table(client.clone(), PARTITIONS).await?;
    let sql = format!("SELECT part, id, v FROM {name}");

    // Barrier 1: capture version 100+p, commit 200+p, execute the captured
    // plan — on recording workers, so the run is pinned to the workers.
    {
        let (worker_urls, receipts, mut workers) =
            spawn_workers_with_task_recording(WORKER_COUNT).await;
        let distributed = distributed_factory(client.clone(), worker_urls, false)?;
        let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;

        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let explain = display_plan_ascii(plan.as_ref(), false);
        assert!(
            plan.is::<DistributedExec>(),
            "the plan must have distributed stages:\n{explain}"
        );
        upsert_shape_rows(&name, snapshot_rows(200, PARTITIONS)).await?;
        let rows = shape_rows(&collect(plan, ctx.task_ctx().clone()).await?);
        assert_eq!(
            sorted_rows(rows),
            snapshot_rows(100, PARTITIONS),
            "the query must keep the file set it captured at planning time"
        );
        assert!(
            recorded_tasks(&receipts) > 0,
            "this test is about the workers' snapshot, not a coordinator-only run"
        );
        workers.abort_all();
    }

    // Barrier 2: capture the 200+p file set, execute on gated workers — wait
    // until every worker's first read is actually parked at the gate (the
    // gate's arrival counter, not a session-builder receipt, which only
    // proves the plan was handed over) — then commit 300+p, open the gate,
    // and read the same stream to the end.
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let (worker_urls, arrived, _handles, mut workers) =
        spawn_gated_workers(WORKER_COUNT, gate_rx).await;
    let distributed = distributed_factory(client.clone(), worker_urls, false)?;
    let ctx = distributed.create_session(&LakeSoulSessionOptions::default())?;

    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    let explain = display_plan_ascii(plan.as_ref(), false);
    assert!(
        plan.is::<DistributedExec>(),
        "the plan must have distributed stages:\n{explain}"
    );
    let mut stream = execute_stream(plan, ctx.task_ctx().clone())?;
    wait_until_all_reached(&arrived, "snapshot worker").await;
    // The commit lands while the query is running and blocked, mid-merge.
    upsert_shape_rows(&name, snapshot_rows(300, PARTITIONS)).await?;
    gate_tx.send(true).map_err(|_| {
        DataFusionError::Execution("the gate receiver was dropped".to_string())
    })?;
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches.push(batch?);
    }
    let rows = shape_rows(&batches);
    assert_eq!(
        sorted_rows(rows),
        snapshot_rows(200, PARTITIONS),
        "a commit landing mid-execution must not enter a running query, and \
         the running query must neither lose nor duplicate rows"
    );

    // A query planned after the commits sees the latest version.
    let rows = shape_rows(&ctx.sql(&sql).await?.collect().await?);
    assert_eq!(
        sorted_rows(rows),
        snapshot_rows(300, PARTITIONS),
        "a query planned after the commits must see every committed version"
    );

    workers.abort_all();
    Ok(())
}

/// Rows of `(part, id, v)` batches, in key order.
fn sorted_rows(mut rows: Vec<(i32, i32, i32)>) -> Vec<(i32, i32, i32)> {
    rows.sort_unstable();
    rows
}

/// Plans `sql` on `ctx` and asserts it has exactly `merge_nodes` merge
/// subtrees, none split across distributed tasks, regardless of their local
/// output lane counts (`assert_merge_work_units_pinned` on `EXPLAIN ANALYZE`).
/// The plan must be distributed: a coordinator-only plan would otherwise pass
/// the task-pinning check vacuously.
///
/// The `EXPLAIN ANALYZE` text must show the merge operators; if a formatting
/// change ever drops them, the check must fail loudly instead of passing
/// silently.
async fn assert_merge_units_pinned(
    ctx: &SessionContext,
    sql: &str,
    merge_nodes: usize,
) -> Result<()> {
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let explain = display_plan_ascii(plan.as_ref(), false);
    assert!(
        plan.is::<DistributedExec>(),
        "the plan must have distributed stages:\n{explain}"
    );
    assert_eq!(
        count_merge_nodes(&plan),
        merge_nodes,
        "unexpected merge nodes for {sql}:\n{explain}"
    );
    let batches =
        collect_within_timeout(ctx, &format!("EXPLAIN ANALYZE {sql}"), EXECUTION_TIMEOUT)
            .await?;
    let explain_analyze =
        datafusion::arrow::util::pretty::pretty_format_batches(&batches)
            .unwrap()
            .to_string();
    assert!(
        explain_analyze.contains("MergeParquetExec")
            || explain_analyze.contains("LakeSoulScanExec"),
        "the analyzed plan must show the merge-on-read scan operators for the \
         pinning check to be about them:\n{explain_analyze}"
    );
    assert_merge_work_units_pinned(&explain_analyze, sql);
    Ok(())
}

// ---------------------------------------------------------------------------
// Failure cleanup and recovery
// ---------------------------------------------------------------------------

/// A read that starts failing mid-query fails the distributed query, drains
/// the tasks from the workers that are still healthy, and — once the fault is
/// removed — leaves the workers and the coordinator usable.
///
/// Runs with `fallback_to_local = false`, so the failed execution cannot hide
/// behind a local rerun: it surfaces as the query's error.
#[test]
fn test_a_failing_read_cleans_up_tasks_and_recovers() {
    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let table = seed_wide_table(Arc::clone(&client), 16, 8).await?;
        let served = Arc::new(AtomicUsize::new(0));
        let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_enabled = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut fault_workers = JoinSet::new();
        let mut urls = Vec::new();
        for _ in 0..WORKER_COUNT {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
            let url = format!("http://{}", listener.local_addr()?);
            urls.push(url.clone());
            let runtime = crate::session::build_worker_runtime_env(
                &CoreArgs::default(),
                ExecutionMemoryArgs::default().create_pool(),
            )?;
            runtime.register_object_store(
                &url::Url::parse("file://")?,
                Arc::new(FailAfterFirstRead {
                    inner: Arc::new(object_store::local::LocalFileSystem::new()),
                    first_served: tokio::sync::Mutex::new(false),
                    served: Arc::clone(&served),
                    failed: Arc::clone(&failed),
                    fail_enabled: Arc::clone(&fail_enabled),
                }),
            );
            let worker = crate::distributed::lakesoul_worker(
                &crate::distributed::LakeSoulWorkerOptions {
                    core_args: CoreArgs::default(),
                    memory_pool: ExecutionMemoryArgs::default().create_pool(),
                    memory_monitor: None,
                    admission: Default::default(),
                    status_heartbeat_interval: std::time::Duration::from_secs(1),
                },
            )?
            .with_runtime_env(runtime);
            let observability = worker.with_observability_service(Arc::new(
                StaticWorkerResolver::new(vec![url]).expect("worker url is well formed"),
            ));
            fault_workers.spawn(async move {
                let _ = tonic::transport::Server::builder()
                    .add_service(worker.into_worker_server())
                    .add_service(observability)
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                        listener,
                    ))
                    .await;
            });
        }
        let mut observers = connect_observers(&urls).await?;
        let factory = distributed_factory(Arc::clone(&client), urls, false)?;
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;

        expect_query_failure_within(&ctx, &format!("select count(*) from {table}"))
            .await?;
        assert!(
            served.load(Ordering::SeqCst) > 0,
            "a read must succeed first"
        );
        assert!(
            failed.load(Ordering::SeqCst),
            "the injected failure must occur"
        );

        // The failure must drain the query's initialized tasks from the
        // workers, not leave them running until their TTL. Empty cache
        // entries recreated by a late `ExecuteTask` hold no plan and are not
        // counted (see `test_dropping_a_running_distributed_stream_stops_the_workers`).
        for (index, observer) in observers.iter_mut().enumerate() {
            wait_until_no_initialized_tasks(
                observer,
                &format!("recovery worker {index}"),
            )
            .await?;
        }

        // Once the fault is removed, the workers serve a full query again.
        fail_enabled.store(false, Ordering::SeqCst);
        let count = collect_within_timeout(
            &ctx,
            &format!("select count(*) from {table}"),
            EXECUTION_TIMEOUT,
        )
        .await
        .expect("the query must succeed once the fault is removed");
        assert_eq!(
            count[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count(*) yields int64")
                .value(0),
            16 * 8,
            "the recovered query must see every row"
        );

        fault_workers.abort_all();
        Ok(())
    });
}

/// A worker that cannot build a session for its tasks fails the query even
/// with `fallback_to_local = true`.
///
/// `fallback_to_local` decides what happens when the distributed *planner*
/// fails (see the gate's unit tests). A task that fails during execution on a
/// worker must surface as the query's error, never as a silent local rerun on
/// the coordinator: a rerun would turn a partial failure into a success and
/// report a result computed from scratch, hiding the broken worker.
#[test]
fn test_a_session_builder_failure_is_not_rerun_locally() {
    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let wide = seed_wide_table(Arc::clone(&client), 32, 32).await?;
        let (urls, mut workers, asked) = spawn_workers_with_one_failing().await;
        let mut observers = connect_observers(&urls[..urls.len() - 1]).await?;
        let factory = distributed_factory(Arc::clone(&client), urls, true)?;
        let ctx = factory.create_session(&LakeSoulSessionOptions::default())?;

        expect_query_failure_within(&ctx, &format!("select count(*) from {wide}"))
            .await?;
        assert!(
            asked.load(Ordering::SeqCst) > 0,
            "the worker that cannot serve has to be given a task for this test to \
             be about its failure, asked {}",
            asked.load(Ordering::SeqCst)
        );
        // Same reasoning as the failing-worker test: only the workers that
        // served a task must drain their initialized tasks; the session-build
        // failure never initialized one and relies on the TTL.
        for (index, observer) in observers.iter_mut().enumerate() {
            wait_until_no_initialized_tasks(observer, &format!("healthy worker {index}"))
                .await?;
        }

        workers.abort_all();
        Ok(())
    });
}

/// End-to-end IVM refresh over the distributed worker cluster.
///
/// The refresh session is built by `IvmRefreshSessionFactory`, so the IVM
/// scan and write sink cross the real worker wire.  The coordinator commits
/// the files the workers wrote; the test then reads the materialized view back
/// and compares it with the source.
#[cfg(feature = "ivm")]
#[test]
fn test_distributed_ivm_refresh_writes_and_commits_on_the_coordinator() {
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use lakesoul_ivm::{
        IvmRuntime, IvmRuntimeConfig, IvmSqlExecutor, IvmTableOptions, row_mv_schema_for,
    };

    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let (urls, mut workers) = spawn_workers(2).await;
        let factory = distributed_factory(Arc::clone(&client), urls, false)?;
        let template = factory.create_session(&LakeSoulSessionOptions::default())?;
        let config = IvmRuntimeConfig::from_session(&template).with_session_factory(
            Arc::new(crate::session::IvmRefreshSessionFactory::new(factory)),
        );
        let runtime = IvmRuntime::from_env_with_config(config).await?;
        runtime.init_schema().await?;
        let suffix = uuid::Uuid::new_v4().simple();
        let dir = std::env::temp_dir().join(format!("lakesoul-ivm-dist-{suffix}"));
        std::fs::create_dir_all(&dir).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, true),
            Field::new("op", DataType::Utf8, false),
        ]));
        let source = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_dist_src_{suffix}"),
                    format!("file://{}", dir.join("src").display()),
                    schema.clone(),
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column("op"),
            )
            .await?;
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_dist_mv_{suffix}"),
                    format!("file://{}", dir.join("mv").display()),
                    row_mv_schema_for(&source.schema, &[])?,
                )
                .with_primary_keys(vec!["k".to_string()]),
            )
            .await?;
        source
            .append_batch(
                runtime.client(),
                RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int64Array::from(vec![1, 2, 3])),
                        Arc::new(Int64Array::from(vec![10, 20, 30])),
                        Arc::new(StringArray::from(vec!["insert", "insert", "insert"])),
                    ],
                )
                .unwrap(),
            )
            .await?;
        let context = SessionContext::new();
        context.register_table(
            source.table_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )?;
        context.register_table(
            mv.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv)),
        )?;
        let executor =
            IvmSqlExecutor::with_shared_runtime(Arc::new(runtime)).with_session(context);
        executor
            .execute(&format!(
                "INSERT INTO {} SELECT k, v, op FROM {}",
                mv.table_name, source.table_name
            ))
            .await?;
        let rows = mv
            .read_current(executor.runtime().client())
            .await?
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>();
        assert_eq!(rows, 3);
        workers.shutdown().await;
        Ok(())
    });
}

/// A fan-out IVM view over a scalar-UDF list column: bootstrap materializes
/// one child row per element for committed parents only, an appended
/// element writes only the new position, and shrinking a parent retracts
/// the dropped positions. Runs under the distributed-test lock because the
/// refresh resolves the UDF from the process-wide IVM config snapshot.
#[cfg(feature = "ivm")]
#[test]
fn test_ivm_fanout_view() {
    use arrow::array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Fields, Schema};
    use datafusion::common::ScalarValue;
    use datafusion::common::scalar::ScalarStructBuilder;
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
    use datafusion::prelude::SessionContext;
    use lakesoul_ivm::{
        IVM_EPOCH_COLUMN, IVM_FANOUT_POS_COLUMN, IVM_ROW_KINDS_COLUMN, IvmRuntime,
        IvmRuntimeConfig, IvmSqlExecutor, IvmTable, IvmTableOptions,
        fanout_mv_schema_for,
    };

    fn fan_udf() -> datafusion::logical_expr::ScalarUDF {
        let fields = Fields::from(vec![
            Field::new("pos", DataType::Int64, true),
            Field::new("val", DataType::Utf8, true),
        ]);
        let item = DataType::Struct(fields.clone());
        let ty = DataType::new_list(item.clone(), true);
        create_udf(
            "fan",
            vec![DataType::Utf8],
            ty.clone(),
            Volatility::Immutable,
            Arc::new(move |args| {
                let input = args[0].clone().into_array_of_size(match &args[0] {
                    ColumnarValue::Array(a) => a.len(),
                    ColumnarValue::Scalar(_) => 1,
                })?;
                let strings =
                    input
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| {
                            datafusion::common::DataFusionError::Execution(
                                "fan: expected JSON text".to_string(),
                            )
                        })?;
                let mut lists = Vec::with_capacity(strings.len());
                for json in strings.iter() {
                    let values: Vec<String> =
                        serde_json::from_str(json.ok_or_else(|| {
                            datafusion::common::DataFusionError::Execution(
                                "fan: NULL input".to_string(),
                            )
                        })?)
                        .map_err(|error| {
                            datafusion::common::DataFusionError::Execution(
                                error.to_string(),
                            )
                        })?;
                    let structs = values
                        .into_iter()
                        .enumerate()
                        .map(|(pos, val)| {
                            ScalarStructBuilder::new()
                                .with_scalar(
                                    fields[0].clone(),
                                    ScalarValue::Int64(Some(pos as i64)),
                                )
                                .with_scalar(
                                    fields[1].clone(),
                                    ScalarValue::Utf8(Some(val)),
                                )
                                .build()
                        })
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    lists.push(ScalarValue::List(ScalarValue::new_list_nullable(
                        &structs, &item,
                    )));
                }
                match &args[0] {
                    ColumnarValue::Scalar(_) => {
                        Ok(ColumnarValue::Scalar(lists.remove(0)))
                    }
                    _ if lists.is_empty() => {
                        Ok(ColumnarValue::Array(arrow::array::new_empty_array(&ty)))
                    }
                    _ => Ok(ColumnarValue::Array(ScalarValue::iter_to_array(lists)?)),
                }
            }),
        )
    }

    async fn append_source(
        source: &IvmTable,
        runtime: &IvmRuntime,
        rows: &[(i64, &str, bool, i64)],
    ) -> Result<()> {
        let batch = RecordBatch::try_new(
            source.schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(BooleanArray::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(vec!["insert"; rows.len()])),
            ],
        )?;
        source.append_batch(runtime.client(), batch).await?;
        Ok(())
    }

    async fn mv_rows(
        mv: &IvmTable,
        runtime: &IvmRuntime,
    ) -> Result<Vec<(i64, i64, i64, i64, String, i64)>> {
        // Read through the IVM table provider: it resolves insert/delete
        // row-kind pairs, which is how downstream views see the MV.
        let ctx = SessionContext::new();
        ctx.register_table(mv.table_name.as_str(), Arc::new(runtime.table_provider(mv)))?;
        let batches = ctx
            .sql(&format!(
                "SELECT k, __ivm_pos, ts, pos, val, __ivm_epoch FROM {}",
                mv.table_name
            ))
            .await?
            .collect()
            .await?;
        let mut rows = Vec::new();
        for batch in &batches {
            let col = |name: &str| batch.column_by_name(name).unwrap();
            let k = col("k").as_any().downcast_ref::<Int64Array>().unwrap();
            let pos = col(IVM_FANOUT_POS_COLUMN)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let ts = col("ts").as_any().downcast_ref::<Int64Array>().unwrap();
            let ep = col("pos").as_any().downcast_ref::<Int64Array>().unwrap();
            let val = col("val").as_any().downcast_ref::<StringArray>().unwrap();
            let epoch = col(IVM_EPOCH_COLUMN)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push((
                    k.value(row),
                    pos.value(row),
                    ts.value(row),
                    ep.value(row),
                    val.value(row).to_string(),
                    epoch.value(row),
                ));
            }
        }
        rows.sort();
        Ok(rows)
    }

    run_distributed_test(async {
        let ctx = SessionContext::new();
        ctx.register_udf(fan_udf());
        let config = IvmRuntimeConfig::from_session(&ctx);
        let runtime = Arc::new(IvmRuntime::from_env_with_config(config).await?);
        runtime.init_schema().await?;
        let suffix = uuid::Uuid::new_v4().simple();
        let dir = std::env::temp_dir().join(format!("lakesoul-ivm-fanout-{suffix}"));
        std::fs::create_dir_all(&dir).unwrap();
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("arr", DataType::Utf8, true),
            Field::new("committed", DataType::Boolean, true),
            Field::new("ts", DataType::Int64, true),
            Field::new("op", DataType::Utf8, false),
        ]));
        let source = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_fan_src_{suffix}"),
                    format!("file://{}", dir.join("src").display()),
                    source_schema,
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column("op"),
            )
            .await?;
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_fan_mv_{suffix}"),
                    format!("file://{}", dir.join("mv").display()),
                    fanout_mv_schema_for(
                        &source.schema,
                        &["k".to_string()],
                        &["ts".to_string()],
                        &[
                            ("pos".to_string(), DataType::Int64),
                            ("val".to_string(), DataType::Utf8),
                        ],
                    )?,
                )
                .with_primary_keys(vec![
                    "k".to_string(),
                    IVM_FANOUT_POS_COLUMN.to_string(),
                ])
                .with_cdc_column(IVM_ROW_KINDS_COLUMN),
            )
            .await?;
        append_source(
            &source,
            &runtime,
            &[(1, r#"["a","b"]"#, true, 10), (2, r#"["x"]"#, false, 20)],
        )
        .await?;

        ctx.register_table(
            source.table_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )?;
        ctx.register_table(
            mv.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv)),
        )?;
        let executor =
            IvmSqlExecutor::with_shared_runtime(runtime.clone()).with_session(ctx);
        let statement = format!(
            "INSERT INTO {} SELECT k, ts, u.pos, u.val \
             FROM (SELECT *, unnest(fan(arr)) AS u FROM {} WHERE committed) t",
            mv.table_name, source.table_name
        );
        executor.execute(&statement).await?;
        let rows = mv_rows(&mv, &runtime).await?;
        assert_eq!(
            rows.iter()
                .map(|r| (r.0, r.1, r.2, r.3, r.4.as_str()))
                .collect::<Vec<_>>(),
            [(1, 0, 10, 0, "a"), (1, 1, 10, 1, "b")],
            "bootstrap: the uncommitted parent contributes nothing"
        );
        let bootstrap_epoch = rows[0].5;

        // Append one element to k=1 (same payload ts): only the new position
        // is written; the existing rows keep their bootstrap epoch.
        append_source(&source, &runtime, &[(1, r#"["a","b","c"]"#, true, 10)]).await?;
        executor.execute(&statement).await?;
        let rows = mv_rows(&mv, &runtime).await?;
        assert_eq!(rows.len(), 3, "{rows:?}");
        let pos2 = rows.iter().find(|r| r.1 == 2).expect("appended element");
        assert_eq!(pos2.4, "c");
        assert!(
            pos2.5 > bootstrap_epoch,
            "appended row carries the new epoch"
        );
        assert_eq!(
            rows.iter().filter(|r| r.5 == bootstrap_epoch).count(),
            2,
            "unchanged positions are not rewritten: {rows:?}"
        );

        // Shrink k=1 to its first element and commit k=2: retractions and
        // late-arriving parents both fold in.
        append_source(
            &source,
            &runtime,
            &[(1, r#"["a"]"#, true, 10), (2, r#"["x","y"]"#, true, 20)],
        )
        .await?;
        executor.execute(&statement).await?;
        let rows = mv_rows(&mv, &runtime).await?;
        assert_eq!(
            rows.iter()
                .map(|r| (r.0, r.1, r.4.as_str()))
                .collect::<Vec<_>>(),
            [(1, 0, "a"), (2, 0, "x"), (2, 1, "y")]
        );
        Ok(())
    });
}

/// IVM compaction discovery over real mirror tables: ensure bootstraps the
/// view chain, the IVM scan matches the plain-SQL scan snapshot for
/// snapshot, and a tick through the IVM path publishes the compaction.
#[cfg(feature = "ivm")]
#[test]
fn test_compaction_ivm_discovery_matches_sql_scan_and_publishes() {
    use crate::distributed::compaction_coordinator::{
        CompactionCoordinator, ExecutionConfig, PolicyConfig,
    };
    use crate::distributed::compaction_discovery::DiscoveryConfig;
    use arrow::array::{BooleanArray, Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use lakesoul_ivm::{IvmRuntime, IvmTable};
    use lakesoul_metadata_proto::entity::{CommitOp, FileOp, TableInfo};

    run_distributed_test(async {
        let source = Arc::new(MetaDataClient::from_env().await?.primary_only().await);
        let suffix = uuid::Uuid::new_v4().simple();
        let name = format!("ivm_disc_{suffix}");
        create_table_with_file_format(
            source.clone(),
            &name,
            LakeSoulIOConfigBuilder::new()
                .with_schema(pk_schema())
                .with_primary_keys(vec!["id".into()])
                .with_hash_bucket_num("1")
                .build(),
            PhysicalFormat::Parquet,
        )
        .await?;
        upsert_pk(&name, vec![1, 2], vec![10, 20]).await?;
        upsert_pk(&name, vec![2, 3], vec![200, 30]).await?;
        let table = source
            .get_table_info_by_table_name(&name, "default")
            .await?
            .unwrap();
        let read = source
            .get_all_partition_info(&table.table_id)
            .await?
            .pop()
            .unwrap();
        assert_eq!(read.snapshot.len(), 2);

        // Real mirror tables in the lakesoul_meta namespace, seeded from the
        // source metadata exactly like the replication subscription lands
        // them (JSON text snapshot/file_ops, rowKinds column).
        let runtime = Arc::new(IvmRuntime::from_env().await?);
        let dir = std::env::temp_dir().join(format!("lakesoul-ivm-disc-{suffix}"));
        std::fs::create_dir_all(&dir).unwrap();
        let nn = |name: &str, ty: DataType| Field::new(name, ty, false);
        let mirror_tables: Vec<(String, SchemaRef, Vec<String>)> = vec![
            (
                "table_info".into(),
                Arc::new(Schema::new(vec![
                    nn("table_id", DataType::Utf8),
                    Field::new("table_namespace", DataType::Utf8, true),
                    Field::new("table_name", DataType::Utf8, true),
                    Field::new("table_path", DataType::Utf8, true),
                    Field::new("table_schema", DataType::Utf8, true),
                    Field::new("properties", DataType::Utf8, true),
                    Field::new("partitions", DataType::Utf8, true),
                    Field::new("domain", DataType::Utf8, true),
                    Field::new("table_schema_arrow_ipc", DataType::Binary, true),
                    Field::new("table_schema_arrow_ipc_json_hash", DataType::Utf8, true),
                    Field::new("creator", DataType::Utf8, true),
                    Field::new("rowKinds", DataType::Utf8, true),
                ])),
                vec!["table_id".into()],
            ),
            (
                "partition_info".into(),
                Arc::new(Schema::new(vec![
                    nn("table_id", DataType::Utf8),
                    nn("partition_desc", DataType::Utf8),
                    nn("version", DataType::Int32),
                    Field::new("commit_op", DataType::Utf8, true),
                    Field::new("timestamp", DataType::Int64, true),
                    Field::new("snapshot", DataType::Utf8, true),
                    Field::new("expression", DataType::Utf8, true),
                    Field::new("domain", DataType::Utf8, true),
                    nn("pinned", DataType::Boolean),
                    Field::new("rowKinds", DataType::Utf8, true),
                ])),
                vec!["table_id".into(), "partition_desc".into(), "version".into()],
            ),
            (
                "data_commit_info".into(),
                Arc::new(Schema::new(vec![
                    nn("table_id", DataType::Utf8),
                    nn("partition_desc", DataType::Utf8),
                    nn("commit_id", DataType::Utf8),
                    Field::new("file_ops", DataType::Utf8, true),
                    Field::new("commit_op", DataType::Utf8, true),
                    Field::new("committed", DataType::Boolean, true),
                    Field::new("timestamp", DataType::Int64, true),
                    Field::new("domain", DataType::Utf8, true),
                    nn("pinned", DataType::Boolean),
                    Field::new("rowKinds", DataType::Utf8, true),
                ])),
                vec![
                    "table_id".into(),
                    "partition_desc".into(),
                    "commit_id".into(),
                ],
            ),
        ];
        // The catalog only exposes registered namespaces; the subscription
        // creates this row in production (`CREATE DATABASE lakesoul_meta`).
        let _ = source
            .create_namespace(lakesoul_metadata_proto::entity::Namespace {
                namespace: "lakesoul_meta".to_string(),
                properties: "{}".to_string(),
                comment: String::new(),
                domain: "public".to_string(),
                creator: "lakesoul_test".to_string(),
            })
            .await;
        for stale in mirror_tables.iter().map(|(n, _, _)| n.as_str()).chain([
            "compaction_heads",
            "compaction_refs",
            "compaction_ops_raw",
            "compaction_ops",
            "compaction_bad_refs",
            "compaction_refs_keys",
            "compaction_bad_keys",
            "compaction_ready",
            "compaction_joined",
            "compaction_del_max",
            "compaction_lookup",
            "compaction_active",
        ]) {
            let _ = source.drop_table(stale, "lakesoul_meta").await;
        }
        // Mirror tables are ordinary (non-internal) LakeSoul tables, as the
        // subscription creates them: the coordinator's plain-SQL scan finds
        // them through the LakeSoul catalog, so they must not carry the
        // IVM-internal property.
        let mut mirror_tables_created: Vec<IvmTable> = Vec::new();
        for (tname, schema, pk) in &mirror_tables {
            let (table_schema, ipc, hash) =
                lakesoul_common::ser::arrow_java::schema_to_metadata_parts(schema);
            let table_id = format!("table_{}", uuid::Uuid::new_v4());
            source
                .create_table(TableInfo {
                    table_id: table_id.clone(),
                    table_name: tname.clone(),
                    table_path: format!("file://{}/mirror/{tname}", dir.display()),
                    table_schema,
                    table_schema_arrow_ipc: ipc,
                    table_schema_arrow_ipc_json_hash: hash,
                    table_namespace: "lakesoul_meta".to_string(),
                    pg_schema: "public".to_string(),
                    properties: "{\"hashBucketNum\":\"4\",\"file_format\":\"parquet\",\
                                \"lakesoul_cdc_change_column\":\"rowKinds\"}"
                        .to_string(),
                    partitions: format!(";{}", pk.join(",")),
                    domain: "public".to_string(),
                    creator: "lakesoul_test".to_string(),
                })
                .await?;
            let info = source.get_table_info_by_table_id(&table_id).await?.unwrap();
            mirror_tables_created.push(IvmTable::from_table_info(&info)?);
        }
        let ids: Vec<String> = read
            .snapshot
            .iter()
            .map(|u| uuid::Uuid::from_u64_pair(u.high, u.low).to_string())
            .collect();
        let text = |values: &[&str]| Arc::new(StringArray::from(values.to_vec()));
        // table_info row
        {
            let t = &mirror_tables_created[0];
            let b = RecordBatch::try_new(
                t.schema.clone(),
                vec![
                    text(&[&table.table_id]),
                    text(&[&table.table_namespace]),
                    text(&[&table.table_name]),
                    text(&[&table.table_path]),
                    text(&[&table.table_schema]),
                    text(&[&table.properties]),
                    text(&[&table.partitions]),
                    text(&[&table.domain]),
                    Arc::new(arrow::array::BinaryArray::from(vec![
                        table.table_schema_arrow_ipc.as_slice(),
                    ])),
                    text(&[&table.table_schema_arrow_ipc_json_hash]),
                    text(&[&table.creator]),
                    text(&["insert"]),
                ],
            )?;
            t.append_batch(runtime.client(), b).await?;
        }
        // partition_info row
        {
            let t = &mirror_tables_created[1];
            let snapshot_json = serde_json::to_string(&ids)?;
            let commit_op = read.commit_op().as_str_name().to_string();
            let b = RecordBatch::try_new(
                t.schema.clone(),
                vec![
                    text(&[&read.table_id]),
                    text(&[&read.partition_desc]),
                    Arc::new(arrow::array::Int32Array::from(vec![read.version])),
                    text(&[&commit_op]),
                    Arc::new(Int64Array::from(vec![read.timestamp])),
                    text(&[&snapshot_json]),
                    text(&[&read.expression]),
                    text(&[&read.domain]),
                    Arc::new(BooleanArray::from(vec![read.pinned])),
                    text(&["insert"]),
                ],
            )?;
            t.append_batch(runtime.client(), b).await?;
        }
        // data_commit_info rows
        for id in &ids {
            let commit = source
                .get_single_data_commit_info(&table.table_id, &read.partition_desc, id)
                .await?
                .unwrap();
            let ops: Vec<_> = commit
                .file_ops
                .iter()
                .map(|op| {
                    serde_json::json!({
                        "path": op.path,
                        "size": op.size,
                        "file_exist_cols": op.file_exist_cols,
                        "file_op": FileOp::try_from(op.file_op).unwrap().as_str_name()
                    })
                })
                .collect();
            let ops_json = serde_json::to_string(&ops)?;
            let commit_op = commit.commit_op().as_str_name().to_string();
            let t = &mirror_tables_created[2];
            let b = RecordBatch::try_new(
                t.schema.clone(),
                vec![
                    text(&[&commit.table_id]),
                    text(&[&commit.partition_desc]),
                    text(&[id.as_str()]),
                    text(&[&ops_json]),
                    text(&[&commit_op]),
                    Arc::new(BooleanArray::from(vec![commit.committed])),
                    Arc::new(Int64Array::from(vec![commit.timestamp])),
                    text(&[&commit.domain]),
                    Arc::new(BooleanArray::from(vec![commit.pinned])),
                    text(&["insert"]),
                ],
            )?;
            t.append_batch(runtime.client(), b).await?;
        }

        // A synthetic partition whose snapshot has a deleted add, a
        // delete-then-re-add in one commit, and an add deleted by a later
        // commit. The folded chain derives delete markers from file_op; its
        // compaction_active must match the SQL replay exactly.
        let synthetic_id = format!("synthetic_{suffix}");
        let synthetic_root = format!("{}/synthetic", dir.display());
        let synthetic_commits = [
            uuid::Uuid::new_v4().to_string(),
            uuid::Uuid::new_v4().to_string(),
            uuid::Uuid::new_v4().to_string(),
        ];
        let a = format!("{synthetic_root}/a_0000.parquet");
        let b_path = format!("{synthetic_root}/b_0001.parquet");
        let c = format!("{synthetic_root}/c_0000.parquet");
        let add = |path: &str, size: i64| {
            serde_json::json!({
                "path": path,
                "file_op": "add",
                "size": size,
                "file_exist_cols": "id",
            })
        };
        let del = |path: &str| {
            serde_json::json!({
                "path": path,
                "file_op": "del",
                "size": null,
                "file_exist_cols": null,
            })
        };
        let synthetic_ops = [
            serde_json::json!([add(&a, 10), add(&b_path, 20)]),
            serde_json::json!([del(&a), add(&c, 30), del(&b_path), add(&b_path, 20)]),
            serde_json::json!([del(&c)]),
        ];
        {
            let t = &mirror_tables_created[0];
            let b = RecordBatch::try_new(
                t.schema.clone(),
                vec![
                    text(&[&synthetic_id]),
                    text(&["sales"]),
                    text(&["synthetic"]),
                    text(&[&synthetic_root]),
                    text(&["{}"]),
                    text(&["{\"hashBucketNum\":\"4\",\"file_format\":\"parquet\"}"]),
                    text(&[";id"]),
                    text(&["public"]),
                    Arc::new(arrow::array::BinaryArray::from(vec![None::<&[u8]>])),
                    text(&[""]),
                    text(&["lakesoul_test"]),
                    text(&["insert"]),
                ],
            )?;
            t.append_batch(runtime.client(), b).await?;
        }
        {
            let t = &mirror_tables_created[1];
            let snapshot_json = serde_json::to_string(&synthetic_commits)?;
            let b = RecordBatch::try_new(
                t.schema.clone(),
                vec![
                    text(&[&synthetic_id]),
                    text(&["-5"]),
                    Arc::new(arrow::array::Int32Array::from(vec![1])),
                    text(&["AppendCommit"]),
                    Arc::new(Int64Array::from(vec![300i64])),
                    text(&[&snapshot_json]),
                    text(&[""]),
                    text(&["public"]),
                    Arc::new(BooleanArray::from(vec![false])),
                    text(&["insert"]),
                ],
            )?;
            t.append_batch(runtime.client(), b).await?;
        }
        for (index, ops) in synthetic_ops.iter().enumerate() {
            let ops_json = serde_json::to_string(ops)?;
            let t = &mirror_tables_created[2];
            let b = RecordBatch::try_new(
                t.schema.clone(),
                vec![
                    text(&[&synthetic_id]),
                    text(&["-5"]),
                    text(&[&synthetic_commits[index]]),
                    text(&[&ops_json]),
                    text(&["AppendCommit"]),
                    Arc::new(BooleanArray::from(vec![true])),
                    Arc::new(Int64Array::from(vec![100 + 100 * index as i64])),
                    text(&["public"]),
                    Arc::new(BooleanArray::from(vec![false])),
                    text(&["insert"]),
                ],
            )?;
            t.append_batch(runtime.client(), b).await?;
        }

        let (urls, mut workers) = spawn_workers(1).await;
        let factory =
            LakeSoulSessionFactory::new(source.clone(), &Default::default()).unwrap();
        let mirror_session = factory.create_local_session().unwrap();
        let poll_factory = factory.clone();
        let execution = factory
            .with_session_template(crate::create_lakesoul_session_config()?)
            .with_distributed(DistributedOptions::static_workers(urls))
            .create_session(&Default::default())?;
        let mut policy = PolicyConfig::default();
        policy.rolling_enabled = false;
        policy.policy_defaults.level0_file_num_limit = 2;
        let mut coordinator = CompactionCoordinator::new(
            mirror_session,
            DiscoveryConfig {
                ivm_enabled: true,
                ..Default::default()
            },
        )
        .with_execution(
            execution,
            ExecutionConfig {
                policy,
                reader_options: Default::default(),
                writer_options: Default::default(),
                execution_timeout: Duration::from_secs(30),
            },
        );
        coordinator.ensure_ivm_views(&source).await?;

        // The LakeSoul catalog snapshot refreshes in the background; wait
        // until it sees the just-created mirror tables before scanning
        // through the catalog session.
        {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            loop {
                let visible = match poll_factory
                    .create_local_session()
                    .unwrap()
                    .sql("SELECT count(*) FROM lakesoul_meta.partition_info")
                    .await
                {
                    Ok(df) => df.collect().await,
                    Err(error) => Err(error),
                };
                if visible.is_ok() {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "catalog never exposed the mirror tables"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }

        let sql_snapshots = coordinator.scan_active_snapshots().await?;
        let ivm_snapshots = coordinator.scan_ivm_snapshots().await?;
        assert_eq!(
            ivm_snapshots.len(),
            sql_snapshots.len(),
            "snapshot counts differ"
        );
        assert_eq!(
            ivm_snapshots.len(),
            2,
            "exactly the real and synthetic partitions"
        );
        for ivm in &ivm_snapshots {
            let sql = sql_snapshots
                .iter()
                .find(|sql| {
                    sql.table().table_id == ivm.table().table_id
                        && sql.partition().partition_desc
                            == ivm.partition().partition_desc
                })
                .unwrap_or_else(|| {
                    panic!("missing SQL snapshot for {}", ivm.table().table_id)
                });
            assert_eq!(ivm.partition(), sql.partition());
            assert_eq!(
                ivm.active_files(),
                sql.active_files(),
                "IVM discovery must reproduce the SQL replay file for file ({})",
                ivm.table().table_id
            );
        }
        let synthetic = ivm_snapshots
            .iter()
            .find(|snapshot| snapshot.table().table_id == synthetic_id)
            .expect("synthetic snapshot");
        let active: Vec<_> = synthetic
            .active_files()
            .iter()
            .map(|file| {
                (
                    file.file.path.as_str(),
                    file.file.size,
                    file.file.modification_time,
                )
            })
            .collect();
        assert_eq!(
            active,
            vec![(b_path.as_str(), 20, 200)],
            "folded file_op deletes must drop deleted adds and keep the re-add"
        );

        // One coordinator run loop publishes the compaction through the
        // IVM path (2 L0 files, limit 2).
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let shutdown_fut = async move {
            let _ = shutdown_rx.await;
        };
        let run_source = source.clone();
        let run_handle = tokio::spawn(async move {
            coordinator
                .run(&run_source, Duration::from_secs(1), shutdown_fut)
                .await
        });
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let head = source
                .get_all_partition_info(&table.table_id)
                .await?
                .pop()
                .unwrap();
            if head.commit_op() == CommitOp::CompactionCommit {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "compaction was not published within the deadline"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let _ = shutdown_tx.send(());
        run_handle.await??;
        let head = source
            .get_all_partition_info(&table.table_id)
            .await?
            .pop()
            .unwrap();
        let files = source
            .get_data_file_infos_of_single_partition(&head)
            .await?;
        assert_eq!(files.len(), 1, "two L0 inputs merge into one output");
        workers.shutdown().await;
        source.drop_table(&name, "default").await?;
        Ok(())
    });
}

/// Mirror-SQL cleanup discovery must reproduce the source-PG planner
/// exactly: same candidates, and a plan whose retired
/// versions/commits/paths match the PG plan on identical metadata
/// (the head xmin differs by construction and same_plan ignores it).
#[cfg(feature = "ivm")]
#[test]
fn test_clean_mirror_sql_plan_matches_source_pg_plan() {
    use crate::distributed::clean_discovery::MirrorCleanDiscovery;
    use arrow::array::{BooleanArray, Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use lakesoul_ivm::{IvmRuntime, IvmTable};
    use lakesoul_metadata::partition_cleanup::{
        CleanupCandidate, CleanupKind, PlanResult,
    };
    use lakesoul_metadata_proto::entity::{FileOp, TableInfo};

    run_distributed_test(async {
        let source = Arc::new(MetaDataClient::from_env().await?.primary_only().await);
        let suffix = uuid::Uuid::new_v4().simple();
        let name = format!("clean_disc_{suffix}");
        create_table_with_file_format(
            source.clone(),
            &name,
            LakeSoulIOConfigBuilder::new()
                .with_schema(pk_schema())
                .with_primary_keys(vec!["id".into()])
                .with_hash_bucket_num("1")
                .build(),
            PhysicalFormat::Parquet,
        )
        .await?;
        upsert_pk(&name, vec![1, 2], vec![10, 20]).await?;
        let table = source
            .get_table_info_by_table_name(&name, "default")
            .await?
            .unwrap();

        // Replace the generated log with the deterministic fixture the
        // metadata planner tests use: v1 (ts=2, Append, [c1]) and v2
        // (ts=3, UpdateCommit, [c2]); c1 adds old+shared, c2 adds
        // shared+new and deletes old.
        let c1 = "00000000-0000-0000-0000-000000000001";
        let c2 = "00000000-0000-0000-0000-000000000002";
        let pool = source.pooled_client().lock().await.clone();
        let db = pool.get(lakesoul_metadata::QueryType::RW).await?;
        db.batch_execute(&format!(
            "delete from partition_info where table_id='{tid}';
             delete from data_commit_info where table_id='{tid}';
             update table_info set properties='{{\"partition.ttl\":\"1\"}}' where table_id='{tid}';
             insert into data_commit_info(table_id,partition_desc,commit_id,file_ops,commit_op,committed,pinned,timestamp)
             values ('{tid}','', '{c1}',
               array[row('old','add',10,'')::public.data_file_op,row('shared','add',10,'')::public.data_file_op],
               'AppendCommit',true,false,2),
              ('{tid}','', '{c2}',
               array[row('shared','add',10,'')::public.data_file_op,row('new','add',10,'')::public.data_file_op,row('old','del',10,'')::public.data_file_op],
               'UpdateCommit',true,false,3);
             insert into partition_info(table_id,partition_desc,version,timestamp,snapshot,commit_op,pinned)
             values ('{tid}','',1,2,array['{c1}'::uuid],'AppendCommit',false),
                    ('{tid}','',2,3,array['{c2}'::uuid],'UpdateCommit',false);",
            tid = table.table_id,
        ))
        .await?;

        // Mirror tables seeded from the same PG rows, JSON-encoded
        // exactly like the replication subscription lands them.
        let runtime = Arc::new(IvmRuntime::from_env().await?);
        let dir = std::env::temp_dir().join(format!("lakesoul-clean-disc-{suffix}"));
        std::fs::create_dir_all(&dir).unwrap();
        let nn = |name: &str, ty: DataType| Field::new(name, ty, false);
        let mirror_tables: Vec<(String, SchemaRef, Vec<String>)> = vec![
            (
                "table_info".into(),
                Arc::new(Schema::new(vec![
                    nn("table_id", DataType::Utf8),
                    Field::new("table_namespace", DataType::Utf8, true),
                    Field::new("table_name", DataType::Utf8, true),
                    Field::new("table_path", DataType::Utf8, true),
                    Field::new("table_schema", DataType::Utf8, true),
                    Field::new("properties", DataType::Utf8, true),
                    Field::new("partitions", DataType::Utf8, true),
                    Field::new("domain", DataType::Utf8, true),
                    Field::new("table_schema_arrow_ipc", DataType::Binary, true),
                    Field::new("table_schema_arrow_ipc_json_hash", DataType::Utf8, true),
                    Field::new("creator", DataType::Utf8, true),
                    Field::new("rowKinds", DataType::Utf8, true),
                ])),
                vec!["table_id".into()],
            ),
            (
                "partition_info".into(),
                Arc::new(Schema::new(vec![
                    nn("table_id", DataType::Utf8),
                    nn("partition_desc", DataType::Utf8),
                    nn("version", DataType::Int32),
                    Field::new("commit_op", DataType::Utf8, true),
                    Field::new("timestamp", DataType::Int64, true),
                    Field::new("snapshot", DataType::Utf8, true),
                    Field::new("expression", DataType::Utf8, true),
                    Field::new("domain", DataType::Utf8, true),
                    nn("pinned", DataType::Boolean),
                    Field::new("rowKinds", DataType::Utf8, true),
                ])),
                vec!["table_id".into(), "partition_desc".into(), "version".into()],
            ),
            (
                "data_commit_info".into(),
                Arc::new(Schema::new(vec![
                    nn("table_id", DataType::Utf8),
                    nn("partition_desc", DataType::Utf8),
                    nn("commit_id", DataType::Utf8),
                    Field::new("file_ops", DataType::Utf8, true),
                    Field::new("commit_op", DataType::Utf8, true),
                    Field::new("committed", DataType::Boolean, true),
                    Field::new("timestamp", DataType::Int64, true),
                    Field::new("domain", DataType::Utf8, true),
                    nn("pinned", DataType::Boolean),
                    Field::new("rowKinds", DataType::Utf8, true),
                ])),
                vec![
                    "table_id".into(),
                    "partition_desc".into(),
                    "commit_id".into(),
                ],
            ),
        ];
        let _ = source
            .create_namespace(lakesoul_metadata_proto::entity::Namespace {
                namespace: "lakesoul_meta".to_string(),
                properties: "{}".to_string(),
                comment: String::new(),
                domain: "public".to_string(),
                creator: "lakesoul_test".to_string(),
            })
            .await;
        for (tname, _, _) in &mirror_tables {
            let _ = source.drop_table(tname, "lakesoul_meta").await;
        }
        let mut mirror_tables_created: Vec<IvmTable> = Vec::new();
        for (tname, schema, pk) in &mirror_tables {
            let (table_schema, ipc, hash) =
                lakesoul_common::ser::arrow_java::schema_to_metadata_parts(schema);
            let table_id = format!("table_{}", uuid::Uuid::new_v4());
            source
                .create_table(TableInfo {
                    table_id: table_id.clone(),
                    table_name: tname.clone(),
                    table_path: format!("file://{}/mirror/{tname}", dir.display()),
                    table_schema,
                    table_schema_arrow_ipc: ipc,
                    table_schema_arrow_ipc_json_hash: hash,
                    table_namespace: "lakesoul_meta".to_string(),
                    pg_schema: "public".to_string(),
                    properties: "{\"hashBucketNum\":\"4\",\"file_format\":\"parquet\",\
                                \"lakesoul_cdc_change_column\":\"rowKinds\"}"
                        .to_string(),
                    partitions: format!(";{}", pk.join(",")),
                    domain: "public".to_string(),
                    creator: "lakesoul_test".to_string(),
                })
                .await?;
            let info = source.get_table_info_by_table_id(&table_id).await?.unwrap();
            mirror_tables_created.push(IvmTable::from_table_info(&info)?);
        }
        let text = |values: &[&str]| Arc::new(StringArray::from(values.to_vec()));
        let table = source
            .get_table_info_by_table_id(&table.table_id)
            .await?
            .unwrap();
        {
            let t = &mirror_tables_created[0];
            let b = RecordBatch::try_new(
                t.schema.clone(),
                vec![
                    text(&[&table.table_id]),
                    text(&[&table.table_namespace]),
                    text(&[&table.table_name]),
                    text(&[&table.table_path]),
                    text(&[&table.table_schema]),
                    text(&[&table.properties]),
                    text(&[&table.partitions]),
                    text(&[&table.domain]),
                    Arc::new(arrow::array::BinaryArray::from(vec![
                        table.table_schema_arrow_ipc.as_slice(),
                    ])),
                    text(&[&table.table_schema_arrow_ipc_json_hash]),
                    text(&[&table.creator]),
                    text(&["insert"]),
                ],
            )?;
            t.append_batch(runtime.client(), b).await?;
        }
        // get_all_partition_info returns only the head version; cleanup
        // needs the full log, so read every version row directly.
        let version_rows = db
            .query(
                "select version,timestamp,commit_op,snapshot,pinned,expression,domain,partition_desc \
                 from partition_info where table_id=$1 order by version",
                &[&table.table_id],
            )
            .await?;
        for version_row in &version_rows {
            let snapshot_ids: Vec<uuid::Uuid> = version_row
                .try_get::<_, Option<Vec<Option<uuid::Uuid>>>>(3)?
                .and_then(|ids| ids.into_iter().collect())
                .expect("fixture snapshots are complete");
            let ids: Vec<String> = snapshot_ids.iter().map(|u| u.to_string()).collect();
            let partition_desc: String = version_row.get(7);
            let t = &mirror_tables_created[1];
            let b = RecordBatch::try_new(
                t.schema.clone(),
                vec![
                    text(&[&table.table_id]),
                    text(&[&partition_desc]),
                    Arc::new(arrow::array::Int32Array::from(vec![
                        version_row.get::<_, i32>(0),
                    ])),
                    text(&[version_row
                        .get::<_, Option<String>>(2)
                        .as_deref()
                        .unwrap_or_default()]),
                    Arc::new(Int64Array::from(vec![
                        version_row.get::<_, Option<i64>>(1).unwrap_or_default(),
                    ])),
                    text(&[&serde_json::to_string(&ids)?]),
                    text(&[version_row
                        .get::<_, Option<String>>(5)
                        .as_deref()
                        .unwrap_or_default()]),
                    text(&[version_row
                        .get::<_, Option<String>>(6)
                        .as_deref()
                        .unwrap_or_default()]),
                    Arc::new(BooleanArray::from(vec![
                        version_row.get::<_, Option<bool>>(4).unwrap_or(false),
                    ])),
                    text(&["insert"]),
                ],
            )?;
            t.append_batch(runtime.client(), b).await?;
            for id in &ids {
                let commit = source
                    .get_single_data_commit_info(&table.table_id, &partition_desc, id)
                    .await?
                    .unwrap();
                let ops: Vec<_> = commit
                    .file_ops
                    .iter()
                    .map(|op| {
                        serde_json::json!({
                            "path": op.path,
                            "size": op.size,
                            "file_exist_cols": op.file_exist_cols,
                            "file_op": FileOp::try_from(op.file_op).unwrap().as_str_name()
                        })
                    })
                    .collect();
                let t = &mirror_tables_created[2];
                let b = RecordBatch::try_new(
                    t.schema.clone(),
                    vec![
                        text(&[&commit.table_id]),
                        text(&[&commit.partition_desc]),
                        text(&[id.as_str()]),
                        text(&[&serde_json::to_string(&ops)?]),
                        text(&[commit.commit_op().as_str_name()]),
                        Arc::new(BooleanArray::from(vec![commit.committed])),
                        Arc::new(Int64Array::from(vec![commit.timestamp])),
                        text(&[&commit.domain]),
                        Arc::new(BooleanArray::from(vec![commit.pinned])),
                        text(&["insert"]),
                    ],
                )?;
                t.append_batch(runtime.client(), b).await?;
            }
        }

        let factory =
            LakeSoulSessionFactory::new(source.clone(), &Default::default()).unwrap();
        // The catalog snapshot refreshes in the background; wait until a
        // fresh session actually sees the seeded rows before scanning.
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let visible = match factory
                .create_local_session()
                .unwrap()
                .sql("SELECT count(*) AS n FROM lakesoul_meta.partition_info")
                .await
            {
                Ok(df) => df.collect().await.map(|batches| {
                    batches.iter().map(|b| b.num_rows()).sum::<usize>() > 0
                        && batches
                            .iter()
                            .flat_map(|b| {
                                b.columns()[0]
                                    .as_any()
                                    .downcast_ref::<arrow::array::Int64Array>()
                                    .map(|a| a.values().iter().sum::<i64>())
                            })
                            .sum::<i64>()
                            >= 2
                }),
                Err(error) => Err(error),
            };
            if matches!(visible, Ok(true)) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "catalog never exposed the seeded mirror rows"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let session = factory.create_local_session().unwrap();
        let mut discovery = MirrorCleanDiscovery::new(
            session,
            source.clone(),
            "lakesoul_meta".into(),
            false,
        );
        let now_ms = 90_000_000;
        let candidate = CleanupCandidate {
            table_id: table.table_id.clone(),
            partition_desc: String::new(),
            kind: CleanupKind::History,
        };
        let mirrored = discovery.scan_candidates(now_ms, 100, false).await?;
        assert!(
            mirrored.contains(&candidate),
            "mirror scan must propose the history candidate: {mirrored:?}"
        );
        let pg_plan = source
            .plan_partition_cleanup(&candidate, now_ms, 100)
            .await?;
        let mirror_plan = discovery.plan(&candidate, now_ms, 100).await?;
        let (PlanResult::Ready(pg_plan), PlanResult::Ready(mirror_plan)) =
            (pg_plan, mirror_plan)
        else {
            panic!("both planners must produce a ready plan here");
        };
        assert!(
            mirror_plan.same_plan(&pg_plan),
            "mirror plan {mirror_plan:?} != pg plan {pg_plan:?}"
        );
        assert_eq!(mirror_plan.versions(), &[1]);
        assert_eq!(mirror_plan.paths(), &["old".to_string()]);

        // IVM mode: bootstrap the stats views, then the incremental
        // scan must propose the same candidate and plan identically.
        discovery.ensure_ivm_views(&source).await?;
        let ivm_candidates = discovery.scan_candidates(now_ms, 100, false).await?;
        assert!(
            ivm_candidates.contains(&candidate),
            "IVM scan must propose the history candidate: {ivm_candidates:?}"
        );
        let ivm_plan = discovery.plan(&candidate, now_ms, 100).await?;
        let PlanResult::Ready(ivm_plan) = ivm_plan else {
            panic!("IVM-mode plan must be ready");
        };
        assert!(
            ivm_plan.same_plan(&pg_plan),
            "IVM-mode plan {ivm_plan:?} != pg plan {pg_plan:?}"
        );
        source.drop_table(&name, "default").await?;
        Ok(())
    });
}

/// Scaling probe for IVM cleanup discovery (manual, `#[ignore]`):
/// at P partitions × H versions, time `scan_candidates` (stats-chain
/// refresh + candidate scan) with no delta and with a one-partition
/// delta, IVM mode vs mirror-SQL mode. The IVM numbers should stay
/// flat in P at fixed delta; the SQL numbers group-by the whole
/// mirror version log every tick.
#[cfg(feature = "ivm")]
#[test]
#[ignore]
fn test_clean_ivm_scan_scaling_bench() {
    use crate::distributed::clean_discovery::MirrorCleanDiscovery;
    use arrow::array::{BooleanArray, Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use lakesoul_ivm::{IvmRuntime, IvmTable};
    use lakesoul_metadata_proto::entity::TableInfo;

    run_distributed_test(async {
        let source = Arc::new(MetaDataClient::from_env().await?.primary_only().await);
        let runtime = Arc::new(IvmRuntime::from_env().await?);
        let suffix = uuid::Uuid::new_v4().simple();
        let dir = std::env::temp_dir().join(format!("lakesoul-clean-bench-{suffix}"));
        std::fs::create_dir_all(&dir).unwrap();
        let nn = |name: &str, ty: DataType| Field::new(name, ty, false);
        let mirror_schemas: Vec<(String, SchemaRef, Vec<String>)> = vec![
            (
                "table_info".into(),
                Arc::new(Schema::new(vec![
                    nn("table_id", DataType::Utf8),
                    Field::new("table_namespace", DataType::Utf8, true),
                    Field::new("table_name", DataType::Utf8, true),
                    Field::new("table_path", DataType::Utf8, true),
                    Field::new("table_schema", DataType::Utf8, true),
                    Field::new("properties", DataType::Utf8, true),
                    Field::new("partitions", DataType::Utf8, true),
                    Field::new("domain", DataType::Utf8, true),
                    Field::new("table_schema_arrow_ipc", DataType::Binary, true),
                    Field::new("table_schema_arrow_ipc_json_hash", DataType::Utf8, true),
                    Field::new("creator", DataType::Utf8, true),
                    Field::new("rowKinds", DataType::Utf8, true),
                ])),
                vec!["table_id".into()],
            ),
            (
                "partition_info".into(),
                Arc::new(Schema::new(vec![
                    nn("table_id", DataType::Utf8),
                    nn("partition_desc", DataType::Utf8),
                    nn("version", DataType::Int32),
                    Field::new("commit_op", DataType::Utf8, true),
                    Field::new("timestamp", DataType::Int64, true),
                    Field::new("snapshot", DataType::Utf8, true),
                    Field::new("expression", DataType::Utf8, true),
                    Field::new("domain", DataType::Utf8, true),
                    nn("pinned", DataType::Boolean),
                    Field::new("rowKinds", DataType::Utf8, true),
                ])),
                vec!["table_id".into(), "partition_desc".into(), "version".into()],
            ),
            (
                "data_commit_info".into(),
                Arc::new(Schema::new(vec![
                    nn("table_id", DataType::Utf8),
                    nn("partition_desc", DataType::Utf8),
                    nn("commit_id", DataType::Utf8),
                    Field::new("file_ops", DataType::Utf8, true),
                    Field::new("commit_op", DataType::Utf8, true),
                    Field::new("committed", DataType::Boolean, true),
                    Field::new("timestamp", DataType::Int64, true),
                    Field::new("domain", DataType::Utf8, true),
                    nn("pinned", DataType::Boolean),
                    Field::new("rowKinds", DataType::Utf8, true),
                ])),
                vec![
                    "table_id".into(),
                    "partition_desc".into(),
                    "commit_id".into(),
                ],
            ),
        ];
        let _ = source
            .create_namespace(lakesoul_metadata_proto::entity::Namespace {
                namespace: "lakesoul_meta".to_string(),
                properties: "{}".to_string(),
                comment: String::new(),
                domain: "public".to_string(),
                creator: "lakesoul_test".to_string(),
            })
            .await;
        let drop_all = |source: &MetaDataClient| {
            let source = source.clone();
            async move {
                for stale in [
                    "table_info",
                    "partition_info",
                    "data_commit_info",
                    "clean_versions",
                    "clean_oldest",
                    "clean_latest",
                    "clean_replaced",
                    "clean_unknown",
                ] {
                    let _ = source.drop_table(stale, "lakesoul_meta").await;
                }
            }
        };
        let base_ts: i64 = 1_700_000_000_000;
        let now_ms = base_ts + 100_000;
        let retention_ms: i64 = 31_536_000_000;
        let fake_table = "clean-bench-table";
        for (partitions, versions_per_partition) in
            [(100usize, 20i32), (1_000, 20), (10_000, 20), (10_000, 100)]
        {
            drop_all(&source).await;
            let mut tables: Vec<IvmTable> = Vec::new();
            for (tname, schema, pk) in &mirror_schemas {
                let (table_schema, ipc, hash) =
                    lakesoul_common::ser::arrow_java::schema_to_metadata_parts(schema);
                let table_id = format!("table_{}", uuid::Uuid::new_v4());
                source
                    .create_table(TableInfo {
                        table_id: table_id.clone(),
                        table_name: tname.clone(),
                        table_path: format!("file://{}/mirror/{tname}", dir.display()),
                        table_schema,
                        table_schema_arrow_ipc: ipc,
                        table_schema_arrow_ipc_json_hash: hash,
                        table_namespace: "lakesoul_meta".to_string(),
                        pg_schema: "public".to_string(),
                        properties:
                            "{\"hashBucketNum\":\"4\",\"file_format\":\"parquet\",\
                                    \"lakesoul_cdc_change_column\":\"rowKinds\"}"
                                .to_string(),
                        partitions: format!(";{}", pk.join(",")),
                        domain: "public".to_string(),
                        creator: "lakesoul_test".to_string(),
                    })
                    .await?;
                let info = source.get_table_info_by_table_id(&table_id).await?.unwrap();
                tables.push(IvmTable::from_table_info(&info)?);
            }
            let text = |values: &[&str]| Arc::new(StringArray::from(values.to_vec()));
            // table_info: one row for the fake user table.
            {
                let b = RecordBatch::try_new(
                    tables[0].schema.clone(),
                    vec![
                        text(&[fake_table]),
                        text(&["default"]),
                        text(&["bench"]),
                        text(&["file:///bench"]),
                        text(&["[]"]),
                        text(&["{}"]),
                        text(&[";"]),
                        text(&["public"]),
                        Arc::new(arrow::array::BinaryArray::from(vec![b"".as_slice()])),
                        text(&[""]),
                        text(&["lakesoul_test"]),
                        text(&["insert"]),
                    ],
                )?;
                tables[0].append_batch(runtime.client(), b).await?;
            }
            // Versions + commits in chunks.
            let total = partitions * versions_per_partition as usize;
            let chunk = 8192usize;
            let mut done = 0usize;
            while done < total {
                let n = chunk.min(total - done);
                let mut pds: Vec<String> = Vec::new();
                let mut vers: Vec<i32> = Vec::new();
                let mut ops_: Vec<String> = Vec::new();
                let mut tss: Vec<i64> = Vec::new();
                let mut snaps: Vec<String> = Vec::new();
                let mut cids: Vec<String> = Vec::new();
                let mut cops: Vec<String> = Vec::new();
                let mut cts: Vec<i64> = Vec::new();
                for idx in done..done + n {
                    let p = idx / versions_per_partition as usize;
                    let v = (idx % versions_per_partition as usize) as i32 + 1;
                    let pd = format!("p={p:05}");
                    let cid = uuid::Uuid::from_u128(((p as u128) << 32) | v as u128)
                        .to_string();
                    let op = if v == versions_per_partition {
                        "CompactionCommit"
                    } else {
                        "AppendCommit"
                    };
                    pds.push(pd);
                    vers.push(v);
                    ops_.push(op.to_string());
                    tss.push(base_ts + i64::from(v) * 1000);
                    snaps.push(serde_json::json!([cid]).to_string());
                    cids.push(cid);
                    cops.push(
                        serde_json::json!([{
                            "path": format!("/data/{p}/{v}.parquet"),
                            "file_op": "add",
                            "size": 10,
                            "file_exist_cols": "id"
                        }])
                        .to_string(),
                    );
                    cts.push(base_ts + i64::from(v) * 1000);
                }
                let sa = |v: Vec<String>| Arc::new(StringArray::from(v));
                let rep = |s: &str| Arc::new(StringArray::from(vec![s.to_string(); n]));
                let b = RecordBatch::try_new(
                    tables[1].schema.clone(),
                    vec![
                        sa(vec![fake_table.to_string(); n]),
                        sa(pds.clone()),
                        Arc::new(arrow::array::Int32Array::from(vers.clone())),
                        sa(ops_.clone()),
                        Arc::new(Int64Array::from(tss.clone())),
                        sa(snaps.clone()),
                        rep(""),
                        rep("public"),
                        Arc::new(BooleanArray::from(vec![false; n])),
                        rep("insert"),
                    ],
                )?;
                tables[1].append_batch(runtime.client(), b).await?;
                let b = RecordBatch::try_new(
                    tables[2].schema.clone(),
                    vec![
                        sa(vec![fake_table.to_string(); n]),
                        sa(pds),
                        sa(cids),
                        sa(cops),
                        sa(ops_),
                        Arc::new(BooleanArray::from(vec![true; n])),
                        Arc::new(Int64Array::from(cts)),
                        rep("public"),
                        Arc::new(BooleanArray::from(vec![false; n])),
                        rep("insert"),
                    ],
                )?;
                tables[2].append_batch(runtime.client(), b).await?;
                done += n;
            }
            let factory =
                LakeSoulSessionFactory::new(source.clone(), &Default::default()).unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            loop {
                let visible = match factory
                    .create_local_session()
                    .unwrap()
                    .sql("SELECT count(*) AS n FROM lakesoul_meta.partition_info")
                    .await
                {
                    Ok(df) => df.collect().await.map(|batches| {
                        batches
                            .iter()
                            .flat_map(|b| {
                                b.column(0)
                                    .as_any()
                                    .downcast_ref::<arrow::array::Int64Array>()
                                    .map(|a| a.values().iter().sum::<i64>())
                            })
                            .sum::<i64>()
                            >= total as i64
                    }),
                    Err(error) => Err(error),
                };
                if matches!(visible, Ok(true)) {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "catalog never exposed seeded mirror rows at P={partitions}"
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            let mut ivm_discovery = MirrorCleanDiscovery::new(
                factory.create_local_session().unwrap(),
                source.clone(),
                "lakesoul_meta".into(),
                false,
            );
            let t0 = std::time::Instant::now();
            ivm_discovery.ensure_ivm_views(&source).await?;
            eprintln!(
                "CLEANBENCH P={partitions} H={versions_per_partition} bootstrap_ms={}",
                t0.elapsed().as_millis()
            );
            let sql_discovery = MirrorCleanDiscovery::new(
                factory.create_local_session().unwrap(),
                source.clone(),
                "lakesoul_meta".into(),
                false,
            );
            let median = |mut v: Vec<u128>| {
                v.sort();
                v[v.len() / 2]
            };
            let mut ivm_noop = Vec::new();
            let mut sql_noop = Vec::new();
            for round in 0..3 {
                let t = std::time::Instant::now();
                let c = ivm_discovery
                    .scan_candidates(now_ms, retention_ms, false)
                    .await?;
                assert!(c.is_empty());
                let ms = t.elapsed().as_millis();
                eprintln!(
                    "CLEANBENCH P={partitions} H={versions_per_partition} noop round={round} ivm_ms={ms}"
                );
                ivm_noop.push(ms);
                let t = std::time::Instant::now();
                let c = sql_discovery
                    .scan_candidates(now_ms, retention_ms, false)
                    .await?;
                assert!(c.is_empty());
                let ms = t.elapsed().as_millis();
                eprintln!(
                    "CLEANBENCH P={partitions} H={versions_per_partition} noop round={round} sql_ms={ms}"
                );
                sql_noop.push(ms);
            }
            eprintln!(
                "CLEANBENCH P={partitions} noop ivm_ms={} sql_ms={}",
                median(ivm_noop),
                median(sql_noop)
            );
            let mut ivm_delta = Vec::new();
            let mut sql_delta = Vec::new();
            for round in 0..3usize {
                let p = round * 977 % partitions;
                let v = versions_per_partition + 1 + round as i32;
                let pd = format!("p={p:05}");
                let cid =
                    uuid::Uuid::from_u128(((p as u128) << 32) | 9000 + round as u128)
                        .to_string();
                let b = RecordBatch::try_new(
                    tables[1].schema.clone(),
                    vec![
                        text(&[fake_table]),
                        text(&[pd.as_str()]),
                        Arc::new(arrow::array::Int32Array::from(vec![v])),
                        text(&["AppendCommit"]),
                        Arc::new(Int64Array::from(vec![now_ms])),
                        text(&[&serde_json::json!([cid.as_str()]).to_string()]),
                        text(&[""]),
                        text(&["public"]),
                        Arc::new(BooleanArray::from(vec![false])),
                        text(&["insert"]),
                    ],
                )?;
                tables[1].append_batch(runtime.client(), b).await?;
                let ops_json = serde_json::json!([{
                    "path": format!("/data/{p}/{v}.parquet"),
                    "file_op": "add",
                    "size": 10,
                    "file_exist_cols": "id"
                }])
                .to_string();
                let b = RecordBatch::try_new(
                    tables[2].schema.clone(),
                    vec![
                        text(&[fake_table]),
                        text(&[pd.as_str()]),
                        text(&[cid.as_str()]),
                        text(&[ops_json.as_str()]),
                        text(&["AppendCommit"]),
                        Arc::new(BooleanArray::from(vec![true])),
                        Arc::new(Int64Array::from(vec![now_ms])),
                        text(&["public"]),
                        Arc::new(BooleanArray::from(vec![false])),
                        text(&["insert"]),
                    ],
                )?;
                tables[2].append_batch(runtime.client(), b).await?;
                let t = std::time::Instant::now();
                let c = ivm_discovery
                    .scan_candidates(now_ms, retention_ms, false)
                    .await?;
                assert!(c.is_empty());
                let ms = t.elapsed().as_millis();
                eprintln!(
                    "CLEANBENCH P={partitions} H={versions_per_partition} delta round={round} ivm_ms={ms}"
                );
                ivm_delta.push(ms);
                let t = std::time::Instant::now();
                let c = sql_discovery
                    .scan_candidates(now_ms, retention_ms, false)
                    .await?;
                assert!(c.is_empty());
                let ms = t.elapsed().as_millis();
                eprintln!(
                    "CLEANBENCH P={partitions} H={versions_per_partition} delta round={round} sql_ms={ms}"
                );
                sql_delta.push(ms);
            }
            eprintln!(
                "CLEANBENCH P={partitions} delta1part ivm_ms={} sql_ms={}",
                median(ivm_delta),
                median(sql_delta)
            );
        }
        Ok(())
    });
}

/// A network partition between the coordinator and a worker during a
/// distributed IVM refresh must fail the statement without publishing rows;
/// once the link is restored the retry completes the same window.
#[cfg(feature = "ivm")]
#[test]
fn test_distributed_ivm_network_partition_fails_cleanly_and_recovers() {
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use lakesoul_ivm::{
        IvmRuntime, IvmRuntimeConfig, IvmSqlExecutor, IvmTableOptions, row_mv_schema_for,
    };

    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        // Each worker holds its first task for two seconds, so the network
        // can be cut while a task is provably in flight on the worker.
        let (worker_urls, receipts, mut workers) =
            spawn_slow_workers_with_task_recording(2, Duration::from_secs(2)).await;
        let (proxy_urls, proxies, mut proxy_tasks) =
            spawn_partition_proxies(worker_urls).await;
        let factory = distributed_factory(Arc::clone(&client), proxy_urls, false)?;
        let template = factory.create_session(&LakeSoulSessionOptions::default())?;
        let config = IvmRuntimeConfig::from_session(&template).with_session_factory(
            Arc::new(crate::session::IvmRefreshSessionFactory::new(factory)),
        );
        let runtime = IvmRuntime::from_env_with_config(config).await?;
        runtime.init_schema().await?;
        let suffix = uuid::Uuid::new_v4().simple();
        let dir = std::env::temp_dir().join(format!("lakesoul-ivm-net-{suffix}"));
        std::fs::create_dir_all(&dir).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, true),
            Field::new("op", DataType::Utf8, false),
        ]));
        let source = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_net_src_{suffix}"),
                    format!("file://{}", dir.join("src").display()),
                    schema.clone(),
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column("op"),
            )
            .await?;
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_net_mv_{suffix}"),
                    format!("file://{}", dir.join("mv").display()),
                    row_mv_schema_for(&source.schema, &[])?,
                )
                .with_primary_keys(vec!["k".to_string()]),
            )
            .await?;
        source
            .append_batch(
                runtime.client(),
                RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int64Array::from(vec![1, 2, 3])),
                        Arc::new(StringArray::from(vec!["a", "b", "c"])),
                        Arc::new(StringArray::from(vec!["insert", "insert", "insert"])),
                    ],
                )
                .unwrap(),
            )
            .await?;
        let context = SessionContext::new();
        context.register_table(
            source.table_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )?;
        context.register_table(
            mv.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv)),
        )?;
        let sql = format!(
            "INSERT INTO {} SELECT * FROM {}",
            mv.table_name, source.table_name
        );
        let executor = Arc::new(
            IvmSqlExecutor::with_shared_runtime(Arc::new(runtime)).with_session(context),
        );

        let handle = {
            let executor = Arc::clone(&executor);
            let sql = sql.clone();
            tokio::spawn(async move { executor.execute(&sql).await })
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            if receipts
                .iter()
                .any(|count| count.load(Ordering::SeqCst) > 0)
            {
                break;
            }
            assert!(
                !handle.is_finished(),
                "the refresh finished without dispatching a task to a worker"
            );
            assert!(
                tokio::time::Instant::now() < deadline,
                "no worker received a task in time"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Cut the worker(s) holding a task.  Every stage output is needed for
        // a correct result, so the refresh must fail.
        for (index, count) in receipts.iter().enumerate() {
            if count.load(Ordering::SeqCst) > 0 {
                proxies[index].partition();
            }
        }
        let failed = tokio::time::timeout(Duration::from_secs(30), handle)
            .await
            .expect("the partitioned refresh must not hang")
            .expect("the refresh task must not panic");
        assert!(
            failed.is_err(),
            "the refresh must fail while the worker link is down: {failed:?}"
        );
        assert_eq!(
            mv.read_current(executor.runtime().client())
                .await?
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            0,
            "a partitioned refresh must not publish rows"
        );

        // Heal the link.  The retry runs the same window from scratch and
        // publishes it exactly once.
        for proxy in &proxies {
            proxy.heal();
        }
        let retried =
            tokio::time::timeout(Duration::from_secs(60), executor.execute(&sql))
                .await
                .expect("the retry must not hang")?;
        assert!(retried.epoch.is_some());
        assert_eq!(
            mv.read_current(executor.runtime().client())
                .await?
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            3,
            "the retry after the healed network must publish every row once"
        );

        proxy_tasks.shutdown().await;
        workers.shutdown().await;
        Ok(())
    });
}

/// A downstream view reads another view's materialized table.  The chain
/// scheduler must refresh the upstream first on the coordinator, wait for its
/// commit, and only then refresh the downstream view.
#[cfg(feature = "ivm")]
#[test]
fn test_distributed_ivm_chain_refreshes_upstream_first() {
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use lakesoul_ivm::{
        IvmRuntime, IvmRuntimeConfig, IvmSqlExecutor, IvmTableOptions, RefreshAction,
        row_mv_schema_for,
    };

    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let (urls, mut workers) = spawn_workers(2).await;
        let factory = distributed_factory(Arc::clone(&client), urls, false)?;
        let template = factory.create_session(&LakeSoulSessionOptions::default())?;
        let config = IvmRuntimeConfig::from_session(&template).with_session_factory(
            Arc::new(crate::session::IvmRefreshSessionFactory::new(factory)),
        );
        let runtime = IvmRuntime::from_env_with_config(config).await?;
        runtime.init_schema().await?;
        let suffix = uuid::Uuid::new_v4().simple();
        let dir = std::env::temp_dir().join(format!("lakesoul-ivm-chain-{suffix}"));
        std::fs::create_dir_all(&dir).unwrap();
        let source_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, true),
            Field::new("op", DataType::Utf8, false),
        ]));
        let source = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_chain_src_{suffix}"),
                    format!("file://{}", dir.join("src").display()),
                    source_schema.clone(),
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column("op"),
            )
            .await?;
        let upstream = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_chain_up_{suffix}"),
                    format!("file://{}", dir.join("up").display()),
                    row_mv_schema_for(&source.schema, &[])?,
                )
                .with_primary_keys(vec!["k".to_string()]),
            )
            .await?;
        let downstream = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_chain_down_{suffix}"),
                    format!("file://{}", dir.join("down").display()),
                    row_mv_schema_for(
                        &upstream.schema,
                        &["k".to_string(), "v".to_string()],
                    )?,
                )
                .with_primary_keys(vec!["k".to_string()]),
            )
            .await?;
        source
            .append_batch(
                runtime.client(),
                RecordBatch::try_new(
                    source_schema,
                    vec![
                        Arc::new(Int64Array::from(vec![1, 2, 3])),
                        Arc::new(Int64Array::from(vec![10, 20, 30])),
                        Arc::new(StringArray::from(vec!["insert", "insert", "insert"])),
                    ],
                )
                .unwrap(),
            )
            .await?;
        let context = SessionContext::new();
        for table in [&source, &upstream, &downstream] {
            context.register_table(
                table.table_name.as_str(),
                Arc::new(runtime.table_provider(table)),
            )?;
        }
        let executor =
            IvmSqlExecutor::with_shared_runtime(Arc::new(runtime)).with_session(context);
        executor
            .execute(&format!(
                "INSERT INTO {} SELECT * FROM {}",
                upstream.table_name, source.table_name
            ))
            .await?;
        executor
            .execute(&format!(
                "INSERT INTO {} SELECT k, v FROM {}",
                downstream.table_name, upstream.table_name
            ))
            .await?;
        let runtime = executor.runtime();
        source
            .append_batch(
                runtime.client(),
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("k", DataType::Int64, false),
                        Field::new("v", DataType::Int64, true),
                        Field::new("op", DataType::Utf8, false),
                    ])),
                    vec![
                        Arc::new(Int64Array::from(vec![4])),
                        Arc::new(Int64Array::from(vec![40])),
                        Arc::new(StringArray::from(vec!["insert"])),
                    ],
                )
                .unwrap(),
            )
            .await?;
        let refreshed = runtime.refresh_view_chain(&downstream.table_id).await?;
        assert_eq!(refreshed.len(), 2);
        assert_eq!(refreshed[0].view_id, upstream.table_id);
        assert!(matches!(
            refreshed[0].action,
            RefreshAction::Incremental | RefreshAction::Rebuilt
        ));
        assert!(refreshed[0].epoch.is_some());
        assert_eq!(refreshed[1].view_id, downstream.table_id);
        assert!(matches!(
            refreshed[1].action,
            RefreshAction::Incremental | RefreshAction::Rebuilt
        ));
        assert!(refreshed[1].epoch.is_some());
        let rows = downstream
            .read_current(runtime.client())
            .await?
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>();
        assert_eq!(rows, 4);
        workers.shutdown().await;
        Ok(())
    });
}

/// A worker that fails session construction while `fail` is set.
#[derive(Clone)]
struct SwitchableSessionBuilder {
    fail: Arc<std::sync::atomic::AtomicBool>,
    asked: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl datafusion_distributed::WorkerSessionBuilder for SwitchableSessionBuilder {
    async fn build_session_state(
        &self,
        ctx: datafusion_distributed::WorkerQueryContext,
    ) -> datafusion::common::Result<datafusion::execution::SessionState> {
        if self.fail.load(Ordering::SeqCst) {
            self.asked.fetch_add(1, Ordering::SeqCst);
            return Err(datafusion::common::DataFusionError::Execution(
                "injected worker session failure".to_string(),
            ));
        }
        crate::distributed::LakeSoulWorkerSessionBuilder
            .build_session_state(ctx)
            .await
    }
}

/// A worker failure during a distributed refresh must leave no committed MV
/// rows.  Clearing the fault and retrying the same pending window must then
/// complete the refresh on the same cluster.
#[cfg(feature = "ivm")]
#[test_log::test]
fn test_distributed_ivm_worker_failure_leaves_no_commit_and_retries() {
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use lakesoul_ivm::{
        IvmRuntime, IvmRuntimeConfig, IvmSqlExecutor, IvmTableOptions, row_mv_schema_for,
    };

    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let asked = Arc::new(AtomicUsize::new(0));
        let mut urls = Vec::new();
        let mut workers = JoinSet::new();
        for _ in 0..2 {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
            urls.push(format!("http://{}", listener.local_addr()?));
            let runtime_env = crate::session::build_worker_runtime_env(
                &CoreArgs::default(),
                ExecutionMemoryArgs::default().create_pool(),
            )?;
            let worker = Worker::from_session_builder(SwitchableSessionBuilder {
                fail: Arc::clone(&fail),
                asked: Arc::clone(&asked),
            })
            .with_runtime_env(runtime_env)
            .with_version(crate::distributed::DISTRIBUTED_PROTOCOL_VERSION);
            workers.spawn(async move {
                let _ = tonic::transport::Server::builder()
                    .add_service(worker.into_worker_server())
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await;
            });
        }

        let factory = distributed_factory(Arc::clone(&client), urls, false)?;
        let template = factory.create_session(&LakeSoulSessionOptions::default())?;
        let config = IvmRuntimeConfig::from_session(&template).with_session_factory(
            Arc::new(crate::session::IvmRefreshSessionFactory::new(factory)),
        );
        let runtime = IvmRuntime::from_env_with_config(config).await?;
        runtime.init_schema().await?;
        let suffix = uuid::Uuid::new_v4().simple();
        let dir = std::env::temp_dir().join(format!("lakesoul-ivm-fail-{suffix}"));
        std::fs::create_dir_all(&dir).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, true),
            Field::new("op", DataType::Utf8, false),
        ]));
        let source = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_fail_src_{suffix}"),
                    format!("file://{}", dir.join("src").display()),
                    schema.clone(),
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column("op"),
            )
            .await?;
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_fail_mv_{suffix}"),
                    format!("file://{}", dir.join("mv").display()),
                    row_mv_schema_for(&source.schema, &[])?,
                )
                .with_primary_keys(vec!["k".to_string()]),
            )
            .await?;
        source
            .append_batch(
                runtime.client(),
                RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int64Array::from(vec![1, 2, 3])),
                        Arc::new(StringArray::from(vec!["a", "b", "c"])),
                        Arc::new(StringArray::from(vec!["insert", "insert", "insert"])),
                    ],
                )
                .unwrap(),
            )
            .await?;
        let context = SessionContext::new();
        context.register_table(
            source.table_name.as_str(),
            Arc::new(runtime.table_provider(&source)),
        )?;
        context.register_table(
            mv.table_name.as_str(),
            Arc::new(runtime.table_provider(&mv)),
        )?;
        let sql = format!(
            "INSERT INTO {} SELECT * FROM {}",
            mv.table_name, source.table_name
        );
        let executor =
            IvmSqlExecutor::with_shared_runtime(Arc::new(runtime)).with_session(context);
        let error = executor.execute(&sql).await.unwrap_err();
        assert!(
            asked.load(Ordering::SeqCst) > 0,
            "the failing workers must have been asked for a task: {error}"
        );
        assert_eq!(
            mv.read_current(executor.runtime().client())
                .await?
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            0,
            "a failed worker must not publish MV rows"
        );
        fail.store(false, Ordering::SeqCst);
        executor.execute(&sql).await?;
        assert_eq!(
            mv.read_current(executor.runtime().client())
                .await?
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            3
        );
        workers.shutdown().await;
        Ok(())
    });
}

/// Read-only `iceberg_fdw` over an FS-layout warehouse must execute its
/// Iceberg scan on distributed workers, with the scan plan and storage
/// properties carried by the Iceberg plan codecs.
#[test]
fn test_iceberg_scan_runs_distributed() {
    run_distributed_test(test_iceberg_scan_runs_distributed_inner());
}

async fn test_iceberg_scan_runs_distributed_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (worker_urls, receipts, mut workers) = spawn_workers_with_task_recording(2).await;
    let factory = distributed_factory_sized(client, worker_urls, 4, Some(1), false)?;

    let fixtures = FixtureCatalog::try_new().await?;
    let iceberg_schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String))
                .into(),
        ])
        .build()?;
    let ident = TableIdent::from_strs(["db", "orders"])?;
    let mut table = fixtures.table(ident, iceberg_schema).create().await?;
    let arrow_schema = table.schema()?;
    let mut append = table.append();
    let mut expected_rows = Vec::new();
    for group in 0..4i32 {
        let ids: Vec<i32> = (0..3).map(|row| group * 3 + row).collect();
        let names: Vec<String> = ids.iter().map(|id| format!("name-{id}")).collect();
        for id in &ids {
            if *id >= 2 {
                expected_rows.push((*id, Some(format!("name-{id}"))));
            }
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int32Array::from(ids)) as ArrayRef,
                Arc::new(StringArray::from(names)) as ArrayRef,
            ],
        )?;
        append = append.file(batch);
    }
    append.commit().await?;

    let metadata_location = table.metadata_location()?.to_string();
    let metadata_path = url::Url::parse(&metadata_location)
        .map_err(|error| {
            DataFusionError::Execution(format!(
                "parse fixture metadata location {metadata_location:?}: {error}"
            ))
        })?
        .to_file_path()
        .map_err(|_| {
            DataFusionError::Execution(format!(
                "fixture metadata location is not a local file URL: {metadata_location:?}"
            ))
        })?;
    let mut warehouse = metadata_path;
    for _ in 0..4 {
        // metadata file, metadata dir, table dir, namespace dir
        if !warehouse.pop() {
            return Err(DataFusionError::Execution(format!(
                "fixture metadata location {metadata_location:?} is too shallow"
            ))
            .into());
        }
    }

    let declared = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let server_options = BTreeMap::from([
        ("catalog_type".to_string(), "fs".to_string()),
        (
            "warehouse".to_string(),
            format!("file://{}", warehouse.display()),
        ),
    ]);
    let table_options = BTreeMap::from([
        ("namespace".to_string(), "db".to_string()),
        ("table_name".to_string(), "orders".to_string()),
    ]);
    let provider =
        iceberg_table_provider(&server_options, &table_options, declared, "orders")
            .await?;

    let context = factory.create_session(&LakeSoulSessionOptions::default())?;
    let catalog = MemoryCatalogProvider::new();
    let schema_provider = MemorySchemaProvider::new();
    schema_provider.register_table("orders".to_string(), provider)?;
    catalog.register_schema("public", Arc::new(schema_provider))?;
    context.register_catalog("iceberg", Arc::new(catalog));

    let sql = "SELECT id, name FROM iceberg.public.orders \
                   WHERE id >= 2 ORDER BY id";
    let plan = context.sql(sql).await?.create_physical_plan().await?;
    assert!(
        plan.is::<DistributedExec>(),
        "Iceberg query must have distributed stages:\n{}",
        display_plan_ascii(plan.as_ref(), false)
    );

    let before: Vec<usize> = receipts
        .iter()
        .map(|received| received.load(Ordering::SeqCst))
        .collect();
    let batches = tokio::time::timeout(Duration::from_secs(60), async {
        context.sql(sql).await?.collect().await
    })
    .await
    .map_err(|_| {
        DataFusionError::Execution("distributed Iceberg query timed out".to_string())
    })??;
    let after: Vec<usize> = receipts
        .iter()
        .map(|received| received.load(Ordering::SeqCst))
        .collect();
    let per_worker: Vec<usize> = after
        .iter()
        .zip(&before)
        .map(|(after, before)| after - before)
        .collect();
    assert!(
        per_worker.iter().any(|count| *count > 0),
        "Iceberg scan tasks must run on workers; per-worker tasks: {per_worker:?}"
    );

    let mut actual_rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            actual_rows.push((ids.value(row), Some(names.value(row).to_string())));
        }
    }
    assert_eq!(actual_rows, expected_rows);
    workers.shutdown().await;
    Ok(())
}

/// A v3 Iceberg table with a Puffin deletion vector must apply the deletion
/// vector on distributed workers, not only on the coordinator.
#[test]
fn test_iceberg_v3_deletion_vector_scan_runs_distributed() {
    run_distributed_test(test_iceberg_v3_deletion_vector_scan_runs_distributed_inner());
}

async fn test_iceberg_v3_deletion_vector_scan_runs_distributed_inner() -> Result<()> {
    let client = Arc::new(MetaDataClient::from_env().await?);
    let (worker_urls, receipts, mut workers) = spawn_workers_with_task_recording(2).await;
    let factory = distributed_factory_sized(client, worker_urls, 4, Some(1), false)?;

    let dir = tempfile::tempdir().unwrap();
    crate::federation::iceberg::test_support::write_v3_deletion_vector_table(dir.path())
        .await;
    let server_options = BTreeMap::from([
        ("catalog_type".to_string(), "fs".to_string()),
        (
            "warehouse".to_string(),
            format!("file://{}", dir.path().display()),
        ),
    ]);
    let table_options = BTreeMap::from([
        ("namespace".to_string(), "db".to_string()),
        ("table_name".to_string(), "orders".to_string()),
    ]);
    let declared = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let provider =
        iceberg_table_provider(&server_options, &table_options, declared, "orders")
            .await?;

    let context = factory.create_session(&LakeSoulSessionOptions::default())?;
    let catalog = MemoryCatalogProvider::new();
    let schema_provider = MemorySchemaProvider::new();
    schema_provider.register_table("orders".to_string(), provider)?;
    catalog.register_schema("public", Arc::new(schema_provider))?;
    context.register_catalog("iceberg", Arc::new(catalog));

    let sql = "SELECT id FROM iceberg.public.orders ORDER BY id";
    let plan = context.sql(sql).await?.create_physical_plan().await?;
    assert!(
        plan.is::<DistributedExec>(),
        "Iceberg v3 query must have distributed stages:\n{}",
        display_plan_ascii(plan.as_ref(), false)
    );
    let before: Vec<usize> = receipts
        .iter()
        .map(|received| received.load(Ordering::SeqCst))
        .collect();
    let batches = tokio::time::timeout(Duration::from_secs(60), async {
        context.sql(sql).await?.collect().await
    })
    .await
    .map_err(|_| {
        DataFusionError::Execution("distributed Iceberg v3 query timed out".to_string())
    })??;
    let after: Vec<usize> = receipts
        .iter()
        .map(|received| received.load(Ordering::SeqCst))
        .collect();
    let per_worker: Vec<usize> = after
        .iter()
        .zip(&before)
        .map(|(after, before)| after - before)
        .collect();
    assert!(
        per_worker.iter().any(|count| *count > 0),
        "Iceberg v3 scan tasks must run on workers; per-worker tasks: {per_worker:?}"
    );

    let mut ids = Vec::new();
    for batch in &batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        ids.extend(values.values().iter().copied());
    }
    assert_eq!(
        ids,
        vec![1, 3, 5],
        "worker-side read must apply the Puffin deletion vector"
    );
    workers.shutdown().await;
    Ok(())
}

/// Exercises the external-file FDW's distributed path against a real
/// S3-compatible service. The object store configuration is carried by the
/// scan plan; the workers never read federation metadata.
///
/// Set `LAKESOUL_TEST_S3_ENDPOINT`, `LAKESOUL_TEST_S3_BUCKET`,
/// `LAKESOUL_TEST_S3_ACCESS_KEY` and `LAKESOUL_TEST_S3_SECRET_KEY` to run it.
#[test]
fn test_external_file_scan_runs_distributed() {
    let (Ok(endpoint), Ok(bucket), Ok(access_key), Ok(secret_key)) = (
        std::env::var("LAKESOUL_TEST_S3_ENDPOINT"),
        std::env::var("LAKESOUL_TEST_S3_BUCKET"),
        std::env::var("LAKESOUL_TEST_S3_ACCESS_KEY"),
        std::env::var("LAKESOUL_TEST_S3_SECRET_KEY"),
    ) else {
        eprintln!("skipping external-file distributed test: S3 env is not set");
        return;
    };

    run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let (worker_urls, mut workers) = spawn_workers(2).await;
        let factory = distributed_factory_with(client, worker_urls, 4, false)?;
        let context = factory.create_session(&LakeSoulSessionOptions::default())?;

        // A process-local counter restarts at zero on every test binary run,
        // while CI runs the same suite against one RustFS bucket several
        // times. Use a UUID so an earlier run's appended file cannot leak
        // into this run's initial read.
        let prefix = format!("external-file-test-{}", uuid::Uuid::new_v4().simple());
        let store = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name(&bucket)
            .with_endpoint(&endpoint)
            .with_region("us-east-1")
            .with_access_key_id(&access_key)
            .with_secret_access_key(&secret_key)
            .with_virtual_hosted_style_request(false)
            .with_allow_http(true)
            .build()?;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));

        for (name, body) in [
            ("part-0.csv", "id,name\n1,alice\n2,bob\n"),
            ("part-1.csv", "id,name\n3,carol\n"),
        ] {
            store
                .put(
                    &object_store::path::Path::from(format!("{prefix}/csv/{name}")),
                    body.as_bytes().to_vec().into(),
                )
                .await?;
        }
        let json_prefix = format!("{prefix}-json");
        for (name, body) in [
            (
                "part-0.json",
                "{\"id\":1,\"name\":\"alice\"}\n{\"id\":2,\"name\":\"bob\"}\n",
            ),
            ("part-1.json", "{\"id\":3,\"name\":\"carol\"}\n"),
        ] {
            store
                .put(
                    &object_store::path::Path::from(format!("{json_prefix}/{name}")),
                    body.as_bytes().to_vec().into(),
                )
                .await?;
        }

        let parquet_prefix = format!("{prefix}-parquet");
        let parquet_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alice", "bob", "carol"])) as ArrayRef,
            ],
        )?;
        let mut parquet_bytes = Vec::new();
        {
            let mut writer =
                ArrowWriter::try_new(&mut parquet_bytes, Arc::clone(&schema), None)?;
            writer.write(&parquet_batch)?;
            writer.close()?;
        }
        store
            .put(
                &object_store::path::Path::from(format!(
                    "{parquet_prefix}/part-0.parquet"
                )),
                parquet_bytes.into(),
            )
            .await?;

        let store_config = ExternalFileStoreConfig {
            endpoint: Some(endpoint.clone()),
            access_key_id: Some(access_key.clone()),
            secret_access_key: Some(secret_key.clone()),
            session_token: None,
            region: Some("us-east-1".to_string()),
            virtual_host_style: false,
            allow_http: true,
        };
        let store: Arc<dyn ObjectStore> = Arc::new(store);
        let catalog = MemoryCatalogProvider::new();
        let schema_provider = MemorySchemaProvider::new();
        for (name, path, format, extra) in [
            (
                "external_csv_events",
                format!("s3://{bucket}/{prefix}/csv/"),
                "csv",
                Some(("has_header", "true")),
            ),
            (
                "external_json_events",
                format!("s3://{bucket}/{json_prefix}/"),
                "json",
                None,
            ),
            (
                "external_parquet_events",
                format!("s3://{bucket}/{parquet_prefix}/"),
                "parquet",
                None,
            ),
        ] {
            let mut options = BTreeMap::new();
            options.insert("path".to_string(), path);
            options.insert("format".to_string(), format.to_string());
            if let Some((key, value)) = extra {
                options.insert(key.to_string(), value.to_string());
            }
            let spec = ExternalFileSpec::parse(&options)?;
            let provider = ExternalFileTableProvider::try_new_with_store(
                name.to_string(),
                spec,
                Arc::clone(&schema),
                store_config.clone(),
                Arc::clone(&store),
            )?;
            schema_provider.register_table(name.to_string(), Arc::new(provider))?;
        }
        catalog.register_schema("public", Arc::new(schema_provider))?;
        context.register_catalog("external", Arc::new(catalog));

        for table in [
            "external_csv_events",
            "external_json_events",
            "external_parquet_events",
        ] {
            let query =
                format!("SELECT id, name FROM external.public.{table} ORDER BY id");
            let batches = context.sql(&query).await?.collect().await?;
            let rows: Vec<(i64, Option<String>)> = batches
                .iter()
                .flat_map(|batch| {
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let names = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    (0..batch.num_rows())
                        .map(|row| (ids.value(row), Some(names.value(row).to_string())))
                        .collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(
                rows,
                vec![
                    (1, Some("alice".to_string())),
                    (2, Some("bob".to_string())),
                    (3, Some("carol".to_string()))
                ],
                "table {table}"
            );
        }

        context
            .sql("INSERT INTO external.public.external_csv_events VALUES (4, 'dave')")
            .await?
            .collect()
            .await?;
        let batches = context
            .sql("SELECT id, name FROM external.public.external_csv_events ORDER BY id")
            .await?
            .collect()
            .await?;
        let rows: Vec<(i64, Option<String>)> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let names = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| (ids.value(row), Some(names.value(row).to_string())))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            rows,
            vec![
                (1, Some("alice".to_string())),
                (2, Some("bob".to_string())),
                (3, Some("carol".to_string())),
                (4, Some("dave".to_string()))
            ],
            "append"
        );
        workers.shutdown().await;
        Ok(())
    });
}
