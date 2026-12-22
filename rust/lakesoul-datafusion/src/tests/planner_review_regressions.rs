// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Regression coverage for the planner review findings on PR #1512.
//!
//! Correctness tests compare the LakeSoul session's result with an oracle:
//! the same SQL over the same rows in a plain DataFusion session without the
//! extra rules.

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::util::display::array_value_to_string;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::JoinType;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, collect, displayable};
use datafusion::prelude::SessionContext;
use lakesoul_io::config::LakeSoulIOConfigBuilder;
use lakesoul_metadata::{MetaDataClient, MetaDataClientRef};

use crate::Result;
use crate::cli::CoreArgs;
use crate::lakesoul_table::LakeSoulTable;
use crate::planner::semi_anti_join_pushdown::SemiAntiJoinPushdownRule;
use crate::tests::create_table;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn unique(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::new_v4().simple())
}

fn i64_schema(columns: &[&str]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|name| Field::new(*name, DataType::Int64, false))
            .collect::<Vec<_>>(),
    ))
}

/// Builds a batch from row tuples.
fn rows_batch(schema: SchemaRef, rows: &[Vec<i64>]) -> RecordBatch {
    let columns = (0..schema.fields().len())
        .map(|column| {
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row[column]).collect::<Vec<_>>(),
            )) as ArrayRef
        })
        .collect();
    RecordBatch::try_new(schema, columns).unwrap()
}

/// Creates a LakeSoul table and writes `rows` in one commit.
async fn lakesoul_table(
    client: &MetaDataClientRef,
    name: &str,
    columns: &[&str],
    primary_keys: &[&str],
    range_partitions: &[&str],
    hash_bucket_num: Option<usize>,
    rows: &[Vec<i64>],
) -> Result<()> {
    let schema = i64_schema(columns);
    let mut builder = LakeSoulIOConfigBuilder::new()
        .with_schema(Arc::clone(&schema))
        .with_primary_keys(primary_keys.iter().map(|s| s.to_string()).collect())
        .with_range_partitions(range_partitions.iter().map(|s| s.to_string()).collect());
    if let Some(buckets) = hash_bucket_num {
        builder = builder.with_hash_bucket_num(buckets.to_string());
    }
    create_table(Arc::clone(client), name, builder.build()).await?;
    if !rows.is_empty() {
        let table = LakeSoulTable::for_name(name).await?;
        table.execute_upsert(rows_batch(schema, rows)).await?;
    }
    Ok(())
}

async fn lakesoul_session(client: MetaDataClientRef) -> Result<Arc<SessionContext>> {
    lakesoul_session_with_partitions(client, None).await
}

async fn lakesoul_session_with_partitions(
    client: MetaDataClientRef,
    target_partitions: Option<usize>,
) -> Result<Arc<SessionContext>> {
    let mut config = crate::create_lakesoul_session_config()?;
    if let Some(partitions) = target_partitions {
        config = config.with_target_partitions(partitions);
    }
    crate::create_lakesoul_session_ctx_with_config(client, &CoreArgs::default(), config)
}

/// Fact rows that match nothing and fail every `HAVING sum(x) > 10`, so the
/// fact table is the largest leaf and join reorder puts it on the right.
fn fact_filler(n: i64, columns: usize) -> Vec<Vec<i64>> {
    (0..n)
        .map(|i| {
            let mut row: Vec<i64> = (0..columns as i64 - 1)
                .map(|salt| 1_000_000 + scramble(i, 10 + salt) % 1_000_000_000)
                .collect();
            row.push(0);
            row
        })
        .collect()
}

/// Sorted, stringified rows, so results compare independent of order.
fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            out.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).unwrap())
                    .collect(),
            );
        }
    }
    out.sort();
    out
}

/// Runs `sql` over in-memory copies of `tables` (read back from the LakeSoul
/// session) in a plain DataFusion session without the PR's rules.
async fn oracle(ctx: &SessionContext, tables: &[&str], sql: &str) -> Vec<Vec<String>> {
    let plain = SessionContext::new();
    for table in tables {
        let batches = ctx
            .sql(&format!("SELECT * FROM {table}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let schema = batches
            .first()
            .map(|batch| batch.schema())
            .expect("oracle table has rows");
        let mem =
            datafusion::datasource::MemTable::try_new(schema, vec![batches]).unwrap();
        plain.register_table(*table, Arc::new(mem)).unwrap();
    }
    rows(&plain.sql(sql).await.unwrap().collect().await.unwrap())
}

fn run(inner: impl std::future::Future<Output = Result<()>>) {
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(inner)
        .unwrap();
}

/// Deterministic, poorly compressible pseudo-random values.
fn scramble(i: i64, salt: i64) -> i64 {
    let mut x = (i as u64) ^ (salt as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    (x ^ (x >> 31)) as i64 & 0x7FFF_FFFF_FFFF
}

// ---------------------------------------------------------------------------
// Finding 1: AggregateJoinReuseRule ignores the outer join's fact-side key.
// ---------------------------------------------------------------------------

#[test]
fn f1_join_reuse_checks_outer_fact_key() {
    run(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let o = unique("pr1512_f1_o");
        let f = unique("pr1512_f1_f");
        // o is unique on k (single-column PK, no range partitions).
        lakesoul_table(
            &client,
            &o,
            &["k", "d"],
            &["k"],
            &[],
            None,
            &[vec![1, 7], vec![2, 8]],
        )
        .await?;
        // The subquery groups f by k; the outer join uses f.other.
        let mut f_rows = vec![vec![1, 2, 20], vec![2, 1, 1]];
        f_rows.extend(fact_filler(20_000, 3));
        lakesoul_table(&client, &f, &["k", "other", "x"], &[], &[], None, &f_rows)
            .await?;
        let ctx = lakesoul_session(Arc::clone(&client)).await?;
        let sql = format!(
            "SELECT {o}.k, {o}.d, sum({f}.x) AS s FROM {o} JOIN {f} ON {o}.k = {f}.other \
             WHERE {o}.k IN (SELECT k FROM {f} GROUP BY k HAVING sum(x) > 10) \
             GROUP BY {o}.k, {o}.d"
        );
        let df = ctx.sql(&sql).await?;
        let plan = df.clone().into_optimized_plan()?;
        eprintln!("f1 optimized plan:\n{plan}");
        let fired = format!("{plan}").contains("__lakesoul_reused_sum");
        let actual = rows(&df.collect().await?);
        let expected = oracle(&ctx, &[&o, &f], &sql).await;
        eprintln!("f1 rule fired: {fired}; actual {actual:?}; expected {expected:?}");
        assert_eq!(actual, expected, "rewrite fired: {fired}");
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Finding 1: the reuse rewrite still fires when the outer and subquery keys
// are the same fact column.
// ---------------------------------------------------------------------------

#[test]
fn f1_join_reuse_still_fires_for_matching_fact_key() {
    run(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let o = unique("pr1512_f1o_o");
        let f = unique("pr1512_f1o_f");
        lakesoul_table(
            &client,
            &o,
            &["k", "d"],
            &["k"],
            &[],
            None,
            &[vec![1, 7], vec![2, 8]],
        )
        .await?;
        let mut f_rows = vec![vec![1, 2, 20], vec![2, 1, 1]];
        f_rows.extend(fact_filler(20_000, 3));
        lakesoul_table(&client, &f, &["k", "other", "x"], &[], &[], None, &f_rows)
            .await?;
        let ctx = lakesoul_session(Arc::clone(&client)).await?;
        let sql = format!(
            "SELECT {o}.k, {o}.d, sum({f}.x) AS s FROM {o} JOIN {f} ON {o}.k = {f}.k \
             WHERE {o}.k IN (SELECT k FROM {f} GROUP BY k HAVING sum(x) > 10) \
             GROUP BY {o}.k, {o}.d"
        );
        let df = ctx.sql(&sql).await?;
        let plan = df.clone().into_optimized_plan()?;
        let fired = format!("{plan}").contains("__lakesoul_reused_sum");
        let actual = rows(&df.collect().await?);
        let expected = oracle(&ctx, &[&o, &f], &sql).await;
        assert_eq!(actual, expected, "rewrite fired: {fired}");
        assert!(fired, "the valid reuse shape should still fire:\n{plan}");
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Finding 2: a single-column PK is only unique inside a range partition.
// ---------------------------------------------------------------------------

#[test]
fn f2_join_reuse_respects_partition_local_pk() {
    run(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let o = unique("pr1512_f2_o");
        let f = unique("pr1512_f2_f");
        // k = 1 appears in two range partitions with the same group columns.
        lakesoul_table(
            &client,
            &o,
            &["part", "k", "d"],
            &["k"],
            &["part"],
            None,
            &[vec![0, 1, 7], vec![1, 1, 7], vec![0, 2, 8]],
        )
        .await?;
        let mut f_rows = vec![vec![1, 20], vec![2, 3]];
        f_rows.extend(fact_filler(20_000, 2));
        lakesoul_table(&client, &f, &["k", "x"], &[], &[], None, &f_rows).await?;
        let ctx = lakesoul_session(Arc::clone(&client)).await?;
        let sql = format!(
            "SELECT {o}.k, {o}.d, sum({f}.x) AS s FROM {o} JOIN {f} ON {o}.k = {f}.k \
             WHERE {o}.k IN (SELECT k FROM {f} GROUP BY k HAVING sum(x) > 10) \
             GROUP BY {o}.k, {o}.d"
        );
        let df = ctx.sql(&sql).await?;
        let plan = df.clone().into_optimized_plan()?;
        eprintln!("f2 optimized plan:\n{plan}");
        let fired = format!("{plan}").contains("__lakesoul_reused_sum");
        let actual = rows(&df.collect().await?);
        let expected = oracle(&ctx, &[&o, &f], &sql).await;
        eprintln!("f2 rule fired: {fired}; actual {actual:?}; expected {expected:?}");
        assert_eq!(actual, expected, "rewrite fired: {fired}");
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Findings 3 and 4: SemiAntiJoinPushdownRule::push_into_aggregate.
// ---------------------------------------------------------------------------

fn pushdown_contexts() -> (SessionContext, SessionContext) {
    let with_rule = SessionContext::new_with_state(
        SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rule(Arc::new(SemiAntiJoinPushdownRule))
            .build(),
    );
    let without_rule = SessionContext::new();
    (with_rule, without_rule)
}

fn register(ctx: &SessionContext, name: &str, columns: &[&str], rows: &[Vec<i64>]) {
    ctx.register_batch(name, rows_batch(i64_schema(columns), rows))
        .unwrap();
}

#[tokio::test]
async fn f3_push_into_aggregate_rejects_grouping_sets() {
    let (with_rule, without_rule) = pushdown_contexts();
    for ctx in [&with_rule, &without_rule] {
        register(
            ctx,
            "a",
            &["k", "x"],
            &[vec![1, 0], vec![2, 0], vec![3, 100]],
        );
        register(ctx, "b", &["k"], &[vec![1], vec![2], vec![3]]);
        register(ctx, "r", &["k", "v"], &[vec![1, 5], vec![2, 5], vec![3, 5]]);
    }
    // The correlated `t.s > a.x` keeps a join filter on the semi join, so
    // push_down() is skipped and push_into_aggregate() runs.
    let sql = "SELECT a.k, a.x FROM a JOIN b ON a.k = b.k \
               WHERE EXISTS (SELECT 1 FROM \
                 (SELECT k, sum(v) AS s FROM r GROUP BY ROLLUP(k)) t \
                 WHERE t.k = a.k AND t.s > a.x)";
    let expected = rows(
        &without_rule
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap(),
    );
    let df = with_rule.sql(sql).await;
    let df = match df {
        Ok(df) => df,
        Err(error) => panic!("planning failed with the rule: {error}"),
    };
    match df.clone().into_optimized_plan() {
        Ok(plan) => eprintln!("f3 optimized plan:\n{plan}"),
        Err(error) => panic!("optimizing failed with the rule: {error}"),
    }
    let actual = match df.collect().await {
        Ok(batches) => rows(&batches),
        Err(error) => panic!("execution failed with the rule: {error}"),
    };
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn f4_push_into_aggregate_rejects_volatile_dimension() {
    let (with_rule, without_rule) = pushdown_contexts();
    let n = 2000;
    let a: Vec<_> = (1..=n).map(|k| vec![k, 0]).collect();
    let b: Vec<_> = (1..=n).map(|k| vec![k]).collect();
    let r: Vec<_> = (1..=n).map(|k| vec![k, 1]).collect();
    for ctx in [&with_rule, &without_rule] {
        register(ctx, "a", &["k", "x"], &a);
        register(ctx, "b", &["k"], &b);
        register(ctx, "r", &["k", "v"], &r);
    }
    // Every key of `a` has a group in `r` with s = 1 > x = 0, so NOT EXISTS
    // is false for every joined row: the correct result is always empty,
    // whatever subset random() keeps.
    let sql = "SELECT a.k FROM (SELECT * FROM a WHERE random() < 0.5) a \
               JOIN b ON a.k = b.k \
               WHERE NOT EXISTS (SELECT 1 FROM \
                 (SELECT k, sum(v) AS s FROM r GROUP BY k) t \
                 WHERE t.k = a.k AND t.s > a.x)";
    let baseline = without_rule
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(rows(&baseline).is_empty(), "oracle must be empty");
    let df = with_rule.sql(sql).await.unwrap();
    eprintln!(
        "f4 optimized plan:\n{}",
        df.clone().into_optimized_plan().unwrap()
    );
    let actual = rows(&df.collect().await.unwrap());
    assert!(
        actual.is_empty(),
        "anti join kept {} rows that have a matching group",
        actual.len()
    );
}

// ---------------------------------------------------------------------------
// Finding 5: anti joins inherit the semi-join output cap.
// ---------------------------------------------------------------------------

fn contains_anti_join(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let mut found = false;
    plan.apply(|node| {
        if let Some(join) = node.downcast_ref::<HashJoinExec>()
            && matches!(join.join_type(), JoinType::LeftAnti | JoinType::RightAnti)
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    found
}

#[test]
fn f5_anti_join_is_not_estimated_as_tiny() {
    run(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let big = unique("pr1512_f5_big");
        let tiny = unique("pr1512_f5_tiny");
        let mid = unique("pr1512_f5_mid");
        let big_rows: Vec<_> = (0..200_000)
            .map(|i| vec![i, scramble(i, 1) % 50_000, scramble(i, 2)])
            .collect();
        let tiny_rows: Vec<_> = (0..10).map(|i| vec![i]).collect();
        let mid_rows: Vec<_> = (0..20_000)
            .map(|i| vec![scramble(i, 3) % 50_000, scramble(i, 4)])
            .collect();
        lakesoul_table(
            &client,
            &big,
            &["k", "v", "p"],
            &["k"],
            &[],
            None,
            &big_rows,
        )
        .await?;
        lakesoul_table(&client, &tiny, &["k"], &[], &[], None, &tiny_rows).await?;
        lakesoul_table(&client, &mid, &["v", "w"], &[], &[], None, &mid_rows).await?;
        let ctx = lakesoul_session(Arc::clone(&client)).await?;
        // The anti join outputs ~199,990 rows; `mid` has 20,000.
        let sql = format!(
            "SELECT x.k, x.p, {mid}.w FROM \
               (SELECT * FROM {big} WHERE NOT EXISTS \
                  (SELECT 1 FROM {tiny} WHERE {tiny}.k = {big}.k)) x \
             JOIN {mid} ON x.v = {mid}.v"
        );
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        eprintln!(
            "f5 physical plan:\n{}",
            displayable(plan.as_ref()).indent(true)
        );
        let mut build_is_anti = None;
        plan.apply(|node| {
            if let Some(join) = node.downcast_ref::<HashJoinExec>()
                && *join.join_type() == JoinType::Inner
            {
                build_is_anti = Some(contains_anti_join(join.left()));
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(
            build_is_anti,
            Some(false),
            "the ~200k-row anti-join output was chosen as the hash build side \
             over the 20k-row table"
        );
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Finding 7: every provider build lists data files of every partition.
// ---------------------------------------------------------------------------

#[test]
fn f7_provider_build_cost_scales_with_partitions() {
    // The thread-local query counter counts the metadata queries issued while
    // polling this test's future, without seeing other tests' queries.
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(async {
            let client = Arc::new(MetaDataClient::from_env().await?);
            let mut tables = Vec::new();
            for partitions in [1i64, 1000] {
                let name = unique(&format!("pr1512_f7_p{partitions}"));
                let data: Vec<_> = (0..partitions).map(|p| vec![p, p, p]).collect();
                lakesoul_table(
                    &client,
                    &name,
                    &["part", "k", "v"],
                    &["k"],
                    &["part"],
                    None,
                    &data,
                )
                .await?;
                tables.push((partitions, name));
            }
            let mut queries = Vec::new();
            for (partitions, name) in &tables {
                let table_id = LakeSoulTable::for_name(name)
                    .await?
                    .table_info()
                    .table_id
                    .clone();
                crate::datasource::table_provider::clear_table_size_hint(&table_id);

                lakesoul_metadata::reset_test_query_count();
                let hint = crate::datasource::table_provider::load_table_size_hint(
                    &client, &table_id,
                )
                .await;
                let cold_queries = lakesoul_metadata::test_query_count();
                assert!(
                    hint.is_some(),
                    "size hint must resolve for a non-empty table"
                );
                assert_eq!(
                    cold_queries, 2,
                    "cold size hint for {partitions} partitions should use two metadata queries"
                );

                lakesoul_metadata::reset_test_query_count();
                let cached = crate::datasource::table_provider::load_table_size_hint(
                    &client, &table_id,
                )
                .await;
                let cached_queries = lakesoul_metadata::test_query_count();
                assert_eq!(cached, hint);
                assert_eq!(
                    cached_queries, 0,
                    "second size hint lookup must hit the cache"
                );
                eprintln!(
                    "f7: {partitions:>4} partitions: cold size hint used \
                     {cold_queries} metadata queries, cached lookup used {cached_queries}"
                );
                queries.push(format!("SELECT * FROM {name} WHERE part = 0"));
            }
            // First statement on a fresh session (= a new PG connection): the
            // per-session provider cache is empty, while the process-wide size
            // hint is already warm. Interleave both tables in each round so CPU
            // contention affects both measurements similarly.
            let mut times = [Vec::new(), Vec::new()];
            for _ in 0..7 {
                for (index, sql) in queries.iter().enumerate() {
                    let started = Instant::now();
                    let ctx = lakesoul_session(Arc::clone(&client)).await?;
                    ctx.sql(sql).await?.create_physical_plan().await?;
                    times[index].push(started.elapsed().as_secs_f64() * 1000.0);
                }
            }
            let planning: Vec<f64> = times
                .iter_mut()
                .map(|samples| {
                    samples.sort_by(f64::total_cmp);
                    samples[samples.len() / 2]
                })
                .collect();
            eprintln!(
                "f7: fresh-session plan with cached hint: {:.1} ms (1 partition), \
                 {:.1} ms (1000 partitions)",
                planning[0], planning[1]
            );
            // The query reads one partition in both cases; planning it should
            // not grow with the table's partition count. The cold metadata
            // query count above is the deterministic check; this loose timing
            // bound guards against the old per-partition query pattern (~15x).
            assert!(
                planning[1] < planning[0] * 6.0,
                "planning a one-partition SELECT took {:.1} ms on a 1000-partition \
                 table vs {:.1} ms on a 1-partition table",
                planning[1],
                planning[0]
            );
            Ok::<(), rootcause::Report>(())
        })
        .unwrap();
}

// ---------------------------------------------------------------------------
// Finding 8: partial aggregation is dropped for low-cardinality prefixes.
// ---------------------------------------------------------------------------

#[test]
fn f8_low_cardinality_prefix_keeps_partial_aggregate() {
    run(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let name = unique("pr1512_f8");
        let regions = 5;
        let n = 200_000;
        let data: Vec<_> = (0..n).map(|i| vec![i % regions, i, i]).collect();
        lakesoul_table(
            &client,
            &name,
            &["region", "id", "v"],
            &["region", "id"],
            &[],
            Some(4),
            &data,
        )
        .await?;
        let ctx = lakesoul_session_with_partitions(Arc::clone(&client), Some(8)).await?;
        let sql = format!("SELECT region, count(*) FROM {name} GROUP BY region");
        let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
        assert_eq!(rows(&batches).len(), regions as usize);
        eprintln!(
            "f8 executed plan:\n{}",
            displayable(plan.as_ref()).indent(true)
        );
        let mut single_partitioned = false;
        let mut shuffled_rows = 0usize;
        plan.apply(|node| {
            if let Some(aggregate) = node.downcast_ref::<AggregateExec>()
                && aggregate.mode() == &AggregateMode::SinglePartitioned
            {
                single_partitioned = true;
            }
            if let Some(repartition) = node.downcast_ref::<RepartitionExec>()
                && matches!(
                    repartition.partitioning(),
                    datafusion::physical_plan::Partitioning::Hash(..)
                )
                && let Some(metrics) = node.metrics()
            {
                shuffled_rows += metrics.output_rows().unwrap_or(0);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        let partitions = ctx.state().config().target_partitions();
        eprintln!(
            "f8: SinglePartitioned={single_partitioned}, rows through repartitions: \
             {shuffled_rows} (partial aggregation bound: {} = {regions} groups x \
             {partitions} partitions)",
            regions as usize * partitions
        );
        assert!(
            shuffled_rows <= regions as usize * partitions * 2,
            "{shuffled_rows} raw rows shuffled for {regions} groups"
        );
        Ok(())
    });
}

// ---------------------------------------------------------------------------
// Finding 6: `rewrite_multi_use_ctes` output on a distributed session.
// ---------------------------------------------------------------------------

#[test]
fn f6_materialized_cte_runs_on_distributed_session() {
    crate::tests::distributed_tests::run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let name = unique("pr1512_f6");
        let schema = i64_schema(&["part", "b"]);
        crate::tests::create_table_with_file_format(
            Arc::clone(&client),
            &name,
            LakeSoulIOConfigBuilder::new()
                .with_schema(Arc::clone(&schema))
                .with_range_partitions(vec!["part".to_string()])
                .build(),
            lakesoul_io::file_format::PhysicalFormat::Parquet,
        )
        .await?;
        LakeSoulTable::for_name(&name)
            .await?
            .execute_upsert(rows_batch(
                schema,
                &[vec![0, 1], vec![0, 2], vec![1, 11], vec![2, 21]],
            ))
            .await?;

        let (urls, mut workers) = crate::tests::distributed_tests::spawn_workers(3).await;
        let factory = crate::tests::distributed_tests::distributed_factory_sized(
            Arc::clone(&client),
            urls,
            3,
            Some(1),
            false,
        )?;
        let single = lakesoul_session(Arc::clone(&client)).await?;

        // What the PG front end sends after `rewrite_multi_use_ctes` (the CTE
        // is referenced twice), next to the inlined original.
        let body = format!("SELECT part, b FROM {name}");
        let tail = "SELECT part, b FROM t WHERE part = 0 \
                    UNION ALL SELECT part, b FROM t WHERE part = 1";
        let original = format!("WITH t AS ({body}) {tail}");
        let rewritten = format!("WITH t AS MATERIALIZED ({body}) {tail}");
        let expected = rows(&single.sql(&original).await?.collect().await?);

        let mut failures = Vec::new();
        for (label, sql) in [("original", &original), ("rewritten", &rewritten)] {
            let ctx = factory
                .create_session(&crate::session::LakeSoulSessionOptions::default())?;
            let result = async {
                let plan = ctx.sql(sql).await?.create_physical_plan().await?;
                eprintln!(
                    "f6 {label} plan:\n{}",
                    displayable(plan.as_ref()).indent(true)
                );
                Ok::<_, datafusion::error::DataFusionError>(rows(
                    &collect(plan, ctx.task_ctx()).await?,
                ))
            }
            .await;
            match result {
                Ok(actual) if actual == expected => {}
                Ok(actual) => failures.push(format!("{label}: wrong rows {actual:?}")),
                Err(error) => failures.push(format!("{label}: {error}")),
            }
        }
        workers.abort_all();
        assert!(failures.is_empty(), "{failures:#?}");
        Ok(())
    });
}

#[test]
fn f6_non_repeatable_materialized_ctes_stay_single_eval() {
    crate::tests::distributed_tests::run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let name = unique("pr1512_f6_single_eval");
        let schema = i64_schema(&["part", "k"]);
        crate::tests::create_table_with_file_format(
            Arc::clone(&client),
            &name,
            LakeSoulIOConfigBuilder::new()
                .with_schema(Arc::clone(&schema))
                .with_range_partitions(vec!["part".to_string()])
                .build(),
            lakesoul_io::file_format::PhysicalFormat::Parquet,
        )
        .await?;
        let data: Vec<_> = (0..24).map(|part| vec![part, part]).collect();
        LakeSoulTable::for_name(&name)
            .await?
            .execute_upsert(rows_batch(schema, &data))
            .await?;

        let (urls, mut workers) = crate::tests::distributed_tests::spawn_workers(3).await;
        let factory = crate::tests::distributed_tests::distributed_factory_sized(
            Arc::clone(&client),
            urls,
            3,
            Some(1),
            false,
        )?;

        let mut failures = Vec::new();
        for run in 0..4 {
            let ctx = factory
                .create_session(&crate::session::LakeSoulSessionOptions::default())?;
            // An unordered LIMIT is not repeatable: both references must see
            // the same materialized row, and the plan must not duplicate the
            // body into two independent scans.
            let limit_sql = format!(
                "WITH t AS MATERIALIZED (SELECT k FROM {name} LIMIT 1) \
                 SELECT a.k AS x, b.k AS y FROM t a CROSS JOIN t b"
            );
            let result = async {
                let df = ctx.sql(&limit_sql).await?;
                let optimized = df.clone().into_optimized_plan()?;
                let plan_text = optimized.display_indent().to_string();
                if !plan_text.contains("MaterializedCte") {
                    return Ok::<_, datafusion::error::DataFusionError>(Err(format!(
                        "limit run {run}: row-limiting CTE was inlined:\n{plan_text}"
                    )));
                }
                let plan_rows = rows(&df.collect().await?);
                if plan_rows.len() != 1
                    || plan_rows[0].len() != 2
                    || plan_rows[0][0] != plan_rows[0][1]
                {
                    return Ok(Err(format!(
                        "limit run {run}: references saw different rows: {plan_rows:?}"
                    )));
                }
                Ok(Ok(()))
            }
            .await;
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failures.push(error),
                Err(error) => failures.push(format!("limit run {run}: {error}")),
            }

            // A volatile body must be evaluated once, even when the CTE scans
            // a distributed table.
            let volatile_sql = format!(
                "WITH t AS MATERIALIZED (SELECT random() AS x, k FROM {name} \
                 WHERE part = 0) \
                 SELECT a.x = b.x AS same FROM t a CROSS JOIN t b"
            );
            let result = async {
                let df = ctx.sql(&volatile_sql).await?;
                let optimized = df.clone().into_optimized_plan()?;
                let plan_text = optimized.display_indent().to_string();
                if !plan_text.contains("MaterializedCte") {
                    return Ok::<_, datafusion::error::DataFusionError>(Err(format!(
                        "volatile run {run}: volatile CTE was inlined:\n{plan_text}"
                    )));
                }
                let batches = df.collect().await?;
                let values = rows(&batches);
                if values != vec![vec!["true".to_string()]] {
                    return Ok(Err(format!(
                        "volatile run {run}: references saw different random values: {values:?}"
                    )));
                }
                Ok(Ok(()))
            }
            .await;
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failures.push(error),
                Err(error) => failures.push(format!("volatile run {run}: {error}")),
            }
        }
        workers.abort_all();
        assert!(failures.is_empty(), "{failures:#?}");
        Ok(())
    });
}

#[test]
fn f6_order_sensitive_materialized_ctes_stay_single_eval() {
    crate::tests::distributed_tests::run_distributed_test(async {
        let client = Arc::new(MetaDataClient::from_env().await?);
        let name = unique("pr1512_f6_order_sensitive");
        let schema = i64_schema(&["part", "k"]);
        crate::tests::create_table_with_file_format(
            Arc::clone(&client),
            &name,
            LakeSoulIOConfigBuilder::new()
                .with_schema(Arc::clone(&schema))
                .with_range_partitions(vec!["part".to_string()])
                .build(),
            lakesoul_io::file_format::PhysicalFormat::Parquet,
        )
        .await?;
        let data: Vec<_> = (0..24).map(|part| vec![part, part]).collect();
        LakeSoulTable::for_name(&name)
            .await?
            .execute_upsert(rows_batch(schema, &data))
            .await?;

        let (urls, mut workers) = crate::tests::distributed_tests::spawn_workers(3).await;
        let factory = crate::tests::distributed_tests::distributed_factory_sized(
            Arc::clone(&client),
            urls,
            3,
            Some(1),
            false,
        )?;

        let queries = [
            (
                "distinct_on",
                format!(
                    "WITH t AS MATERIALIZED (SELECT DISTINCT ON (k % 2) k, \
                     k % 2 AS g FROM {name}) \
                     SELECT a.k AS x, b.k AS y FROM t a JOIN t b ON a.g = b.g"
                ),
                2usize,
            ),
            (
                "row_number",
                format!(
                    "WITH t AS MATERIALIZED (SELECT k, row_number() OVER () AS rn \
                     FROM {name}) \
                     SELECT a.k AS x, b.k AS y FROM t a JOIN t b ON a.rn = b.rn"
                ),
                24usize,
            ),
            (
                "first_value",
                format!(
                    "WITH t AS MATERIALIZED (SELECT first_value(k) AS k FROM {name}) \
                     SELECT a.k AS x, b.k AS y FROM t a CROSS JOIN t b"
                ),
                1usize,
            ),
        ];
        let mut failures = Vec::new();
        for run in 0..4 {
            for (label, sql, expected_rows) in &queries {
                let ctx = factory
                    .create_session(&crate::session::LakeSoulSessionOptions::default())?;
                let result = async {
                    let df = ctx.sql(sql).await?;
                    let optimized = df.clone().into_optimized_plan()?;
                    let plan_text = optimized.display_indent().to_string();
                    if !plan_text.contains("MaterializedCte") {
                        return Ok::<_, datafusion::error::DataFusionError>(Err(format!(
                            "{label} run {run}: order-sensitive CTE was inlined:\n{plan_text}"
                        )));
                    }
                    let actual = rows(&df.collect().await?);
                    if actual.len() != *expected_rows
                        || actual
                            .iter()
                            .any(|row| row.len() != 2 || row[0] != row[1])
                    {
                        return Ok(Err(format!(
                            "{label} run {run}: references disagreed: {actual:?}"
                        )));
                    }
                    Ok(Ok(()))
                }
                .await;
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => failures.push(error),
                    Err(error) => failures.push(format!("{label} run {run}: {error}")),
                }
            }
        }
        workers.abort_all();
        assert!(failures.is_empty(), "{failures:#?}");
        Ok(())
    });
}
