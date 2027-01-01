// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Derived-table rewriting: a statement whose operator reads a compound
//! subplan (an aggregate over a join) is maintained through an internal
//! derived view, materialized and refreshed automatically.

use std::sync::Arc;

use arrow_array::{
    Array, Date32Array, Decimal128Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::SessionContext;
use lakesoul_ivm::{
    IVM_COUNT_COLUMN, IVM_EPOCH_COLUMN, IVM_NONNULL_COUNT_COLUMN, IVM_ROW_KINDS_COLUMN,
    IVM_SOURCE_COLUMN, IvmRuntime, IvmSqlExecutor, IvmTable, IvmTableOptions,
    PhysicalFormat, RowScalarView, RowView, WindowColumn, WindowFunction,
    WindowGroupSpec, multi_agg_mv_schema_for, multi_window_mv_schema_for_with_payload,
    row_expr_mv_schema_for, row_mv_schema_for, semi_anti_mv_schema_for,
    sum_count_mv_schema_for, top_k_mv_schema_for, window_columns_mv_schema_for,
    window_columns_mv_schema_for_with_payload,
};
use tempfile::tempdir;

const CHANGE_COLUMN: &str = "op";

fn table_path(dir: &tempfile::TempDir, name: &str) -> String {
    format!("file://{}", dir.path().join(name).display())
}

fn source_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn source_batch(rows: &[(i64, &str, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        source_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap()
}

async fn create_source(
    runtime: &IvmRuntime,
    dir: &tempfile::TempDir,
    name: &str,
) -> IvmTable {
    runtime
        .create_table(
            IvmTableOptions::new(name, table_path(dir, name), source_schema())
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap()
}

async fn create_source_no_cdc_parquet(
    runtime: &IvmRuntime,
    dir: &tempfile::TempDir,
    name: &str,
) -> IvmTable {
    let mut options = IvmTableOptions::new(name, table_path(dir, name), source_schema())
        .with_primary_keys(vec!["k".to_string()])
        .with_file_format(PhysicalFormat::Parquet);
    options.hash_bucket_num = "2".to_string();
    runtime.create_table(options).await.unwrap()
}

/// A source whose value column is `w` instead of `v`, so a three-way join can
/// name both sides without the analyzer rejecting a duplicate output column.
fn source_schema_w() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn source_batch_w(rows: &[(i64, &str, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        source_schema_w(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap()
}

fn source_schema_w_date() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new("d", DataType::Date32, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn source_batch_w_date(rows: &[(i64, &str, i64, i32, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        source_schema_w_date(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|row| row.3))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.4))),
        ],
    )
    .unwrap()
}

async fn create_source_w_composite_no_cdc_parquet_date(
    runtime: &IvmRuntime,
    dir: &tempfile::TempDir,
    name: &str,
) -> IvmTable {
    let mut options =
        IvmTableOptions::new(name, table_path(dir, name), source_schema_w_date())
            .with_primary_keys(vec!["g".to_string(), "k".to_string()])
            .with_file_format(PhysicalFormat::Parquet);
    options.hash_bucket_num = "2".to_string();
    runtime.create_table(options).await.unwrap()
}

async fn create_source_w(
    runtime: &IvmRuntime,
    dir: &tempfile::TempDir,
    name: &str,
) -> IvmTable {
    runtime
        .create_table(
            IvmTableOptions::new(name, table_path(dir, name), source_schema_w())
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap()
}

/// The same source without an explicit CDC column: the runtime uses the
/// internal `rowKinds` column, like the TPC-H fixture tables.
async fn create_source_no_cdc(
    runtime: &IvmRuntime,
    dir: &tempfile::TempDir,
    name: &str,
) -> IvmTable {
    runtime
        .create_table(
            IvmTableOptions::new(name, table_path(dir, name), source_schema())
                .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap()
}

/// The lineitem shape: a composite `(orderkey, linenumber)` primary key.
async fn create_source_w_composite_no_cdc(
    runtime: &IvmRuntime,
    dir: &tempfile::TempDir,
    name: &str,
) -> IvmTable {
    runtime
        .create_table(
            IvmTableOptions::new(name, table_path(dir, name), source_schema_w())
                .with_primary_keys(vec!["g".to_string(), "k".to_string()]),
        )
        .await
        .unwrap()
}

/// The logical `g -> sum_v` rows of the MV.
async fn read_sum_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select g, sum_v from mv order by g")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((groups.value(row).to_string(), sums.value(row)));
        }
    }
    rows
}

/// The full recompute of the statement over the current source states.
async fn full_recompute(
    runtime: &IvmRuntime,
    fact: &IvmTable,
    dim: &IvmTable,
) -> Vec<(String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("f", Arc::new(runtime.table_provider(fact)))
        .unwrap();
    context
        .register_table("d", Arc::new(runtime.table_provider(dim)))
        .unwrap();
    let batches = context
        .sql(
            "select f.g as g, sum(d.v) as sum_v from f join d on f.k = d.k \
             where f.op <> 'delete' and d.op <> 'delete' group by f.g order by g",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((groups.value(row).to_string(), sums.value(row)));
        }
    }
    rows
}

/// The derived view id the target reads, when its source is a derived step.
async fn derived_step_view(runtime: &IvmRuntime, mv: &IvmTable) -> Option<String> {
    let spec = runtime
        .metadata()
        .get_view_spec(&mv.table_id)
        .await
        .unwrap()?;
    let source = spec["source_table_id"].as_str()?.to_string();
    runtime
        .metadata()
        .get_view_spec(&source)
        .await
        .unwrap()
        .map(|_| source)
}

/// The sum-count MV schema of an aggregate over a (widened) join MV.
fn aggregate_over_join_mv_schema() -> SchemaRef {
    let join = lakesoul_ivm::wide_keyed_join_view_schema_for(
        &source_schema(),
        &source_schema(),
        &["k".to_string()],
        &["k".to_string()],
        &["k".to_string()],
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "g".to_string(),
                name: "g".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "v".to_string(),
                name: "v".to_string(),
            },
        ],
    )
    .unwrap();
    sum_count_mv_schema_for(&join, &["g".to_string()], Some("v")).unwrap()
}

const STATEMENT: &str = "INSERT INTO {mv} SELECT f.g, SUM(d.v) AS sum_v, \
                         COUNT(*) AS count_v FROM {f} f JOIN {d} d \
                         ON f.k = d.k GROUP BY f.g";

#[test_log::test(tokio::test)]
async fn aggregate_over_join_is_materialized_and_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der_f_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_der_d_{suffix}")).await;
    let mut mv_options = IvmTableOptions::new(
        format!("ivm_der_mv_{suffix}"),
        table_path(&dir, "mv"),
        aggregate_over_join_mv_schema(),
    )
    .with_primary_keys(vec!["g".to_string()]);
    mv_options.hash_bucket_num = "8".to_string();
    let mv = runtime.create_table(mv_options).await.unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = STATEMENT
        .replace("{mv}", &mv.table_name)
        .replace("{f}", &fact.table_name)
        .replace("{d}", &dim.table_name);

    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 20, "insert"),
            (3, "b", 5, "insert"),
        ]),
    )
    .await
    .unwrap();
    dim.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 7, "insert"),
            (1, "y", 100, "insert"),
            (2, "z", 8, "insert"),
        ]),
    )
    .await
    .unwrap();

    // Bootstrap: the join is materialized as the derived step 0.
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_recompute(runtime, &fact, &dim).await
    );
    // The derived step is a registered view (under its table id) whose
    // internal MV table carries the step name.
    let derived_view = derived_step_view(runtime, &mv)
        .await
        .expect("a derived step");
    let derived_table = runtime.open_table_by_id(&derived_view).await.unwrap();
    assert_eq!(
        derived_table.table_name,
        format!("{}__ivm_step0", mv.table_name)
    );
    assert_eq!(derived_table.hash_bucket_num, "8");
    // A keyed lookup routes by the recorded bucket columns.  Leaving them
    // empty makes every before-image lookup scan the whole step table.
    assert_eq!(derived_table.bucket_columns, derived_table.primary_keys);
    let info = runtime
        .metadata()
        .list_views()
        .await
        .unwrap()
        .into_iter()
        .find(|view| view.view_id == derived_view)
        .expect("the derived step is registered");
    assert_eq!(info.status, "active");

    // Incremental: updates and deletes on both sides flow through the step.
    fact.append_batch(
        runtime.client(),
        source_batch(&[(2, "b", 20, "insert"), (3, "b", 5, "delete")]),
    )
    .await
    .unwrap();
    dim.append_batch(
        runtime.client(),
        source_batch(&[(2, "z", 8, "delete"), (4, "w", 30, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_recompute(runtime, &fact, &dim).await
    );
    // An unchanged definition reuses the same derived step.
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        Some(derived_view.as_str())
    );

    // The chain orchestration advances the whole chain (step 0 first).
    dim.append_batch(runtime.client(), source_batch(&[(4, "w", 100, "insert")]))
        .await
        .unwrap();
    let refreshed = runtime.refresh_view_chain(&mv.table_id).await.unwrap();
    let order = refreshed
        .iter()
        .map(|view| view.view_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        order,
        vec![derived_view.as_str(), mv.table_id.as_str()],
        "{refreshed:?}"
    );
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_recompute(runtime, &fact, &dim).await
    );
}

/// The sum-count MV schema of a DISTINCT over a derived join whose computed
/// key has the same name as the join's payload column.
fn case_over_join_mv_schema() -> SchemaRef {
    let join = lakesoul_ivm::wide_keyed_join_view_schema_for(
        &source_schema(),
        &source_schema(),
        &["k".to_string()],
        &["k".to_string()],
        &["k".to_string()],
        &[lakesoul_ivm::JoinOutputColumn {
            side: lakesoul_ivm::JoinSide::Right,
            column: "v".to_string(),
            name: "v".to_string(),
        }],
    )
    .unwrap();
    lakesoul_ivm::sum_count_groups_mv_schema_for(
        &join,
        &["k".to_string(), "v".to_string()],
        &[
            "k".to_string(),
            "CASE WHEN v = 7 THEN 70 ELSE v END".to_string(),
        ],
        None,
        None,
        false,
    )
    .unwrap()
}

const CASE_STATEMENT: &str = "INSERT INTO {mv} SELECT DISTINCT f.k AS k, \
    CASE WHEN d.v = 7 THEN 70 ELSE d.v END AS v \
    FROM {f} f JOIN {d} d ON f.k = d.k";

async fn read_kv_rows(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql(&format!(
            "select k, v from mv where \"{IVM_ROW_KINDS_COLUMN}\" = 'insert' \
             order by k, v"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((keys.value(row), values.value(row)));
        }
    }
    rows
}

async fn full_recompute_case(
    runtime: &IvmRuntime,
    fact: &IvmTable,
    dim: &IvmTable,
) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("f", Arc::new(runtime.table_provider(fact)))
        .unwrap();
    context
        .register_table("d", Arc::new(runtime.table_provider(dim)))
        .unwrap();
    let batches = context
        .sql(
            "select distinct f.k as k, case when d.v = 7 then 70 else d.v end as v \
             from f join d on f.k = d.k \
             where f.op <> 'delete' and d.op <> 'delete' order by k, v",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((keys.value(row), values.value(row)));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn a_distinct_case_over_a_derived_join_keeps_the_computed_key() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_case_f_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_case_d_{suffix}")).await;
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_case_mv_{suffix}"),
                table_path(&dir, "mv"),
                case_over_join_mv_schema(),
            )
            .with_primary_keys(vec!["k".to_string(), "v".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = CASE_STATEMENT
        .replace("{mv}", &mv.table_name)
        .replace("{f}", &fact.table_name)
        .replace("{d}", &dim.table_name);

    fact.append_batch(
        runtime.client(),
        source_batch(&[(1, "a", 10, "insert"), (2, "b", 20, "insert")]),
    )
    .await
    .unwrap();
    dim.append_batch(
        runtime.client(),
        source_batch(&[(1, "x", 7, "insert"), (2, "y", 8, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_kv_rows(runtime, &mv).await,
        full_recompute_case(runtime, &fact, &dim).await
    );

    // The dimension value moves through the derived join and the CASE must
    // recompute instead of falling back to the join's raw payload column.
    dim.append_batch(runtime.client(), source_batch(&[(1, "x", 8, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_kv_rows(runtime, &mv).await,
        full_recompute_case(runtime, &fact, &dim).await
    );
}

#[test_log::test(tokio::test)]
async fn a_shrunken_definition_drops_the_derived_step() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der2_f_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_der2_d_{suffix}")).await;
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der2_mv_{suffix}"),
                table_path(&dir, "mv"),
                aggregate_over_join_mv_schema(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let join_statement = STATEMENT
        .replace("{mv}", &mv.table_name)
        .replace("{f}", &fact.table_name)
        .replace("{d}", &dim.table_name);
    fact.append_batch(
        runtime.client(),
        source_batch(&[(1, "a", 10, "insert"), (2, "b", 20, "insert")]),
    )
    .await
    .unwrap();
    dim.append_batch(runtime.client(), source_batch(&[(1, "x", 7, "insert")]))
        .await
        .unwrap();
    executor.execute(&join_statement).await.unwrap();
    let derived_view = derived_step_view(runtime, &mv)
        .await
        .expect("the join definition has a derived step");

    // The same target switches to a single-source aggregate: the derived
    // step is no longer part of the definition and is dropped.
    let direct = format!(
        "INSERT INTO {} SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v \
         FROM {} GROUP BY g",
        mv.table_name, fact.table_name
    );
    let execution = executor.execute(&direct).await.unwrap();
    assert_eq!(execution.action.label(), "rebuild");
    assert!(
        runtime
            .metadata()
            .get_view_spec(&derived_view)
            .await
            .unwrap()
            .is_none(),
        "the stale derived view is dropped"
    );
    assert!(
        runtime
            .open_table(&format!("{}__ivm_step0", mv.table_name), &mv.namespace)
            .await
            .is_err(),
        "the stale derived table is dropped"
    );
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("a".to_string(), 10), ("b".to_string(), 20)]
    );

    // Re-running the join definition reuses the step name (a fresh table).
    let execution = executor.execute(&join_statement).await.unwrap();
    assert_eq!(execution.action.label(), "rebuild");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_recompute(runtime, &fact, &dim).await
    );
}

#[test_log::test(tokio::test)]
async fn an_unsupported_shape_reports_its_reason() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der3_f_{suffix}")).await;
    let mv = create_source(&runtime, &dir, &format!("ivm_der3_mv_{suffix}")).await;
    let executor = IvmSqlExecutor::new(runtime);
    // `LIMIT` without an `ORDER BY` is not maintained; the statement falls
    // into the Tier-2 fallback, whose schema check reports the shape reason.
    let statement = format!(
        "INSERT INTO {} SELECT k, g, v FROM {} LIMIT 2",
        mv.table_name, fact.table_name
    );
    let error = executor.execute(&statement).await.unwrap_err().to_string();
    assert!(error.contains("not maintained"), "{error}");
}

/// A bushy outer tree: the right side of an outer join is itself an outer
/// join, which becomes a derived step and leaves the outer join a plain
/// two-source shape.  Each side has its own schema, so every payload is a
/// source column.
#[test_log::test(tokio::test)]
async fn a_bushy_outer_tree_makes_the_join_side_a_derived_step() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let op = |values: &[&str]| StringArray::from_iter_values(values.iter().copied());
    let ints = |values: &[i64]| Int64Array::from_iter_values(values.iter().copied());

    let a_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("av", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let a = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_bu_a_{suffix}"),
                table_path(&dir, "a"),
                a_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("b_k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_bu_b_{suffix}"),
                table_path(&dir, "b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["b_k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let c_schema = Arc::new(Schema::new(vec![
        Field::new("c_k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let c = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_bu_c_{suffix}"),
                table_path(&dir, "c"),
                c_schema.clone(),
            )
            .with_primary_keys(vec!["c_k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();

    // The step keeps one payload per side (`b.v AS rv`, `c.k`) and the
    // rewrite widens the compact payloads, so its MV carries the select
    // names the consumer references.
    let step_schema = lakesoul_ivm::wide_keyed_join_view_schema_with_keys(
        &b_schema,
        &c_schema,
        &["b_k".to_string()],
        &["c_k".to_string()],
        &["v".to_string()],
        &lakesoul_ivm::JoinKeyExprs::default(),
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "bv".to_string(),
                // The select list renamed the payload; the step exposes it
                // under the new name and the consuming plan's reference
                // resolves against it.
                name: "rv".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "k".to_string(),
                name: "k".to_string(),
            },
        ],
    )
    .unwrap();
    let step_keys = lakesoul_ivm::keyed_join_output_primary_keys(
        &["b_k".to_string()],
        &["c_k".to_string()],
    );
    let target_schema = lakesoul_ivm::left_join_view_schema_for(
        &a_schema,
        &step_schema,
        &["k".to_string()],
        &step_keys,
        &["k".to_string()],
        "av",
        "rv",
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_bu_mv_{suffix}"),
                table_path(&dir, "mv"),
                target_schema,
            )
            .with_primary_keys(lakesoul_ivm::keyed_join_output_primary_keys(
                &["k".to_string()],
                &step_keys,
            )),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.av, x.rv \
         FROM {} a LEFT JOIN (SELECT b.bv AS rv, c.k \
                              FROM {} b JOIN {} c ON c.v = b.v) x \
         ON x.k = a.k",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );
    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![
                Arc::new(ints(&[1, 2])),
                Arc::new(ints(&[100, 200])),
                Arc::new(op(&["insert", "insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(ints(&[10])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[70])),
                Arc::new(op(&["insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                Arc::new(ints(&[20])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[1])),
                Arc::new(op(&["insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_pairs(runtime, &mv).await,
        full_bushy_pairs(runtime, &a, &b, &c).await
    );
    let step = derived_right_view(runtime, &mv)
        .await
        .expect("the inner join is a derived step");

    // Dropping the inner right row removes the inner match, so the matching
    // outer row loses its payload too.
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                Arc::new(ints(&[20])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[1])),
                Arc::new(op(&["delete"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_pairs(runtime, &mv).await,
        full_bushy_pairs(runtime, &a, &b, &c).await
    );
    assert_eq!(
        derived_right_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
}

/// The derived step behind an outer join's right side, when one exists.
async fn derived_right_view(runtime: &IvmRuntime, mv: &IvmTable) -> Option<String> {
    let spec = runtime
        .metadata()
        .get_view_spec(&mv.table_id)
        .await
        .unwrap()?;
    let right = spec["right_table_id"].as_str()?.to_string();
    runtime
        .metadata()
        .get_view_spec(&right)
        .await
        .unwrap()
        .map(|_| right)
}

/// The full recompute of the bushy statement: every left row with the inner
/// payload it matches (NULL without one).
async fn full_bushy_pairs(
    runtime: &IvmRuntime,
    a: &IvmTable,
    b: &IvmTable,
    c: &IvmTable,
) -> Vec<(i64, Option<i64>)> {
    let context = SessionContext::new();
    for (name, table) in [("a", a), ("b", b), ("c", c)] {
        context
            .register_table(name, Arc::new(runtime.table_provider(table)))
            .unwrap();
    }
    let batches = context
        .sql(
            "select a.av, x.rv from a left join (\
             select b.bv as rv, c.k from b join c on c.v = b.v) x \
             on x.k = a.k order by a.av",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    pair_rows(&batches)
}

/// The `av, bv` payload rows of the target MV, ordered by `av`.  The compact
/// join layout names them `left_value` / `right_value`.
async fn read_pairs(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, Option<i64>)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select left_value as av, right_value as bv from mv order by av")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    pair_rows(&batches)
}

fn pair_rows(batches: &[RecordBatch]) -> Vec<(i64, Option<i64>)> {
    let mut rows = Vec::new();
    for batch in batches {
        let lefts = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let rights = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                lefts.value(row),
                if rights.is_null(row) {
                    None
                } else {
                    Some(rights.value(row))
                },
            ));
        }
    }
    rows
}

/// A join side that is itself a LEFT JOIN: the step materializes a non-null
/// row identity (the encoded right keys), so the outer join reads it as a
/// keyed source and the bushy tree works incrementally.
#[test_log::test(tokio::test)]
async fn a_left_join_side_materializes_a_non_null_row_identity() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let op = |values: &[&str]| StringArray::from_iter_values(values.iter().copied());
    let ints = |values: &[i64]| Int64Array::from_iter_values(values.iter().copied());

    let a_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("av", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let a = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_li_a_{suffix}"),
                table_path(&dir, "a"),
                a_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("b_k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_li_b_{suffix}"),
                table_path(&dir, "b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["b_k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let c_schema = Arc::new(Schema::new(vec![
        Field::new("c_k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let c = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_li_c_{suffix}"),
                table_path(&dir, "c"),
                c_schema.clone(),
            )
            .with_primary_keys(vec!["c_k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();

    // The step is a LEFT JOIN whose MV also carries the non-null row
    // identity, so its key columns are the left keys plus that identity.
    let step_schema = lakesoul_ivm::wide_left_join_view_schema_with_identity(
        &b_schema,
        &c_schema,
        &["b_k".to_string()],
        &["c_k".to_string()],
        &["v".to_string()],
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "bv".to_string(),
                name: "bv".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "k".to_string(),
                name: "k".to_string(),
            },
        ],
    )
    .unwrap();
    let step_keys = {
        // The MV's key columns: the aliased left identity plus the encoded
        // row identity.
        let mut keys =
            lakesoul_ivm::keyed_join_output_primary_keys(&["b_k".to_string()], &[]);
        keys.push(lakesoul_ivm::IVM_PAIR_IDENTITY_COLUMN.to_string());
        keys
    };
    let target_schema = lakesoul_ivm::left_join_view_schema_for(
        &a_schema,
        &step_schema,
        &["k".to_string()],
        &step_keys,
        &["k".to_string()],
        "av",
        "bv",
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_li_mv_{suffix}"),
                table_path(&dir, "mv"),
                target_schema,
            )
            .with_primary_keys(lakesoul_ivm::keyed_join_output_primary_keys(
                &["k".to_string()],
                &step_keys,
            )),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.av, x.bv \
         FROM {} a LEFT JOIN (SELECT b.bv, c.k \
                              FROM {} b LEFT JOIN {} c ON c.v = b.v) x \
         ON x.k = a.k",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );
    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![
                Arc::new(ints(&[1, 2])),
                Arc::new(ints(&[100, 200])),
                Arc::new(op(&["insert", "insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(ints(&[10])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[70])),
                Arc::new(op(&["insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                Arc::new(ints(&[20])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[1])),
                Arc::new(op(&["insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_right_view(runtime, &mv)
        .await
        .expect("the left join is a derived step");
    assert_eq!(
        read_pairs(runtime, &mv).await,
        full_left_side_pairs(runtime, &a, &b, &c).await
    );

    // Deleting the inner right row keeps the inner left row with a NULL
    // payload, which no longer matches the outer key.
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                Arc::new(ints(&[20])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[1])),
                Arc::new(op(&["delete"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_pairs(runtime, &mv).await,
        full_left_side_pairs(runtime, &a, &b, &c).await
    );
    assert_eq!(
        derived_right_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
}

/// The full recompute of the left-join-side statement.
async fn full_left_side_pairs(
    runtime: &IvmRuntime,
    a: &IvmTable,
    b: &IvmTable,
    c: &IvmTable,
) -> Vec<(i64, Option<i64>)> {
    let context = SessionContext::new();
    for (name, table) in [("a", a), ("b", b), ("c", c)] {
        context
            .register_table(name, Arc::new(runtime.table_provider(table)))
            .unwrap();
    }
    let batches = context
        .sql(
            "select a.av, x.bv from a left join (\
             select b.bv, c.k from b left join c on c.v = b.v) x \
             on x.k = a.k order by a.av",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    pair_rows(&batches)
}

/// A join side that is itself a FULL JOIN: both sides may be unmatched, so
/// the step's row identity encodes both sides' keys and the outer join reads
/// the step as a keyed source.
#[test_log::test(tokio::test)]
async fn a_full_join_side_materializes_a_non_null_row_identity() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let op = |values: &[&str]| StringArray::from_iter_values(values.iter().copied());
    let ints = |values: &[i64]| Int64Array::from_iter_values(values.iter().copied());

    let a_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("av", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let a = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_fj_a_{suffix}"),
                table_path(&dir, "a"),
                a_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("b_k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_fj_b_{suffix}"),
                table_path(&dir, "b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["b_k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let c_schema = Arc::new(Schema::new(vec![
        Field::new("c_k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let c = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_fj_c_{suffix}"),
                table_path(&dir, "c"),
                c_schema.clone(),
            )
            .with_primary_keys(vec!["c_k".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();

    // The step keeps one payload per side (`bv` from `b`, `k` from `c`), so
    // the rewrite widens the compact payloads to those names.
    let step_schema = lakesoul_ivm::wide_full_join_view_schema_with_identity(
        &b_schema,
        &c_schema,
        &["b_k".to_string()],
        &["c_k".to_string()],
        &["v".to_string()],
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "bv".to_string(),
                name: "bv".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "k".to_string(),
                name: "k".to_string(),
            },
        ],
    )
    .unwrap();
    let step_keys = vec![lakesoul_ivm::IVM_PAIR_IDENTITY_COLUMN.to_string()];
    let target_schema = lakesoul_ivm::left_join_view_schema_for(
        &a_schema,
        &step_schema,
        &["k".to_string()],
        &step_keys,
        &["k".to_string()],
        "av",
        "bv",
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_fj_mv_{suffix}"),
                table_path(&dir, "mv"),
                target_schema,
            )
            .with_primary_keys(lakesoul_ivm::keyed_join_output_primary_keys(
                &["k".to_string()],
                &step_keys,
            )),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.av, x.bv \
         FROM {} a LEFT JOIN (SELECT b.bv, c.k \
                              FROM {} b FULL JOIN {} c ON c.v = b.v) x \
         ON x.k = a.k",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );
    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![
                Arc::new(ints(&[1, 2])),
                Arc::new(ints(&[100, 200])),
                Arc::new(op(&["insert", "insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(ints(&[10])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[70])),
                Arc::new(op(&["insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                Arc::new(ints(&[20])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[1])),
                Arc::new(op(&["insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_right_view(runtime, &mv)
        .await
        .expect("the full join is a derived step");
    assert_eq!(
        read_pairs(runtime, &mv).await,
        full_full_side_pairs(runtime, &a, &b, &c).await
    );

    // Deleting the matched right row leaves the left row unmatched (its key
    // becomes NULL), so the outer row loses its payload.
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                Arc::new(ints(&[20])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[1])),
                Arc::new(op(&["delete"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_pairs(runtime, &mv).await,
        full_full_side_pairs(runtime, &a, &b, &c).await
    );

    // Re-inserting it restores the match; the step is reused.
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                Arc::new(ints(&[20])),
                Arc::new(ints(&[7])),
                Arc::new(ints(&[1])),
                Arc::new(op(&["insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        read_pairs(runtime, &mv).await,
        full_full_side_pairs(runtime, &a, &b, &c).await
    );
    assert_eq!(
        derived_right_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
}

/// The full recompute of the full-join-side statement.
async fn full_full_side_pairs(
    runtime: &IvmRuntime,
    a: &IvmTable,
    b: &IvmTable,
    c: &IvmTable,
) -> Vec<(i64, Option<i64>)> {
    let context = SessionContext::new();
    for (name, table) in [("a", a), ("b", b), ("c", c)] {
        context
            .register_table(name, Arc::new(runtime.table_provider(table)))
            .unwrap();
    }
    let batches = context
        .sql(
            "select a.av, x.bv from a left join (\
             select b.bv, c.k from b full join c on c.v = b.v) x \
             on x.k = a.k order by a.av",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    pair_rows(&batches)
}

/// A computed projection over a join is materialized as a derived join
/// step; an operator above it can read the step as a normal keyed source.
#[test_log::test(tokio::test)]
async fn a_computed_join_side_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_der13_a_{suffix}")).await;
    let b = create_source(&runtime, &dir, &format!("ivm_der13_b_{suffix}")).await;
    let c = create_source(&runtime, &dir, &format!("ivm_der13_c_{suffix}")).await;
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_COUNT_COLUMN, DataType::Int64, false),
        Field::new(IVM_NONNULL_COUNT_COLUMN, DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der13_mv_{suffix}"),
                table_path(&dir, "mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT y.k AS k, SUM(y.w) AS sum_v FROM (\
           SELECT a.k AS k, x.w AS w FROM {} a JOIN (\
             SELECT b.v * 2 AS w, c.k AS k FROM {} b JOIN {} c ON c.g = b.g\
           ) x ON x.k = a.k\
         ) y GROUP BY y.k",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );
    let runtime = executor.runtime();
    a.append_batch(
        runtime.client(),
        source_batch(&[(200, "ax", 10, "insert"), (201, "ay", 20, "insert")]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        source_batch(&[(100, "x", 3, "insert"), (101, "y", 4, "insert")]),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        source_batch(&[(200, "x", 0, "insert"), (201, "y", 0, "insert")]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_k_sum(executor.runtime(), &mv).await,
        vec![(200, 6), (201, 8)]
    );

    // The computed join side changes with its source.
    b.append_batch(runtime.client(), source_batch(&[(100, "x", 5, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_k_sum(executor.runtime(), &mv).await,
        vec![(200, 10), (201, 8)]
    );

    // A deleted outer row retracts its aggregate group.
    a.append_batch(runtime.client(), source_batch(&[(200, "ax", 10, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_k_sum(executor.runtime(), &mv).await, vec![(201, 8)]);
}

/// A computed aggregate projection is a normal join side: the aggregate
/// step materializes the computed business key and the join reads it.
#[test_log::test(tokio::test)]
async fn a_computed_aggregate_join_side_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = create_source(&runtime, &dir, &format!("ivm_der14_src_{suffix}")).await;
    let dim_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("biz_key", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let dim = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der14_dim_{suffix}"),
                table_path(&dir, "dim"),
                dim_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_COUNT_COLUMN, DataType::Int64, false),
        Field::new(IVM_NONNULL_COUNT_COLUMN, DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der14_mv_{suffix}"),
                table_path(&dir, "mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT j.k AS k, SUM(j.amount) AS sum_v FROM (\
           SELECT a.k AS k, a.sum_v * d.w AS amount \
           FROM (SELECT k, g || '!' AS biz_key, SUM(v) AS sum_v \
                 FROM {} GROUP BY k, g) a \
           JOIN {} d ON d.k = a.k AND d.biz_key = a.biz_key\
         ) j GROUP BY j.k",
        mv.table_name, source.table_name, dim.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 10, "insert"), (2, "b", 20, "insert")]),
        )
        .await
        .unwrap();
    dim.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            dim_schema,
            vec![
                Arc::new(Int64Array::from_iter_values([1_i64, 2])),
                Arc::new(StringArray::from_iter_values(["a!", "b!"])),
                Arc::new(Int64Array::from_iter_values([100_i64, 200])),
                Arc::new(StringArray::from_iter_values(["insert", "insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_k_sum(executor.runtime(), &mv).await,
        vec![(1, 1000), (2, 4000)]
    );

    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 12, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_k_sum(executor.runtime(), &mv).await,
        vec![(1, 1200), (2, 4000)]
    );

    dim.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("biz_key", DataType::Utf8, false),
                Field::new("w", DataType::Int64, false),
                Field::new(CHANGE_COLUMN, DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values([2_i64])),
                Arc::new(StringArray::from_iter_values(["b!"])),
                Arc::new(Int64Array::from_iter_values([200_i64])),
                Arc::new(StringArray::from_iter_values(["delete"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_k_sum(executor.runtime(), &mv).await, vec![(1, 1200)]);
}

/// A `UNION ALL` branch that selects `*` from a derived step hides the
/// bookkeeping columns and joins the other branch through the visible schema.
#[test_log::test(tokio::test)]
async fn a_union_branch_over_a_derived_step_hides_bookkeeping_columns() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = create_source(&runtime, &dir, &format!("ivm_der15_src_{suffix}")).await;
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
        Field::new(IVM_SOURCE_COLUMN, DataType::Int32, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der15_mv_{suffix}"),
                table_path(&dir, "mv"),
                mv_schema,
            )
            .with_primary_keys(vec![IVM_SOURCE_COLUMN.to_string(), "k".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT u.k, u.g, u.v FROM (\
           SELECT k, g, v FROM {} \
           UNION ALL \
           SELECT * FROM (SELECT k, g, v * 2 AS v FROM {}) d\
         ) u",
        mv.table_name, source.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 10, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_union_rows(executor.runtime(), &mv).await,
        vec![(0, 1, 10), (1, 1, 20)]
    );

    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 12, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_union_rows(executor.runtime(), &mv).await,
        vec![(0, 1, 12), (1, 1, 24)]
    );
}

async fn read_union_rows(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i32, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql(&format!(
            "select {source}, k, v from mv order by {source}, k",
            source = IVM_SOURCE_COLUMN
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let sources = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        let keys = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((sources.value(row), keys.value(row), values.value(row)));
        }
    }
    rows
}

async fn read_k_sum(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select k, sum_v from mv order by k")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((keys.value(row), sums.value(row)));
        }
    }
    rows
}

/// The three chain sources: `a LEFT JOIN b LEFT JOIN c`-style fixtures with
/// one distinct payload column each.
struct ChainSources {
    dir: tempfile::TempDir,
    a: IvmTable,
    b: IvmTable,
    c: IvmTable,
    a_schema: Arc<Schema>,
    b_schema: Arc<Schema>,
    c_schema: Arc<Schema>,
}

async fn chain_sources(runtime: &IvmRuntime, tag: &str) -> ChainSources {
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("av", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("b_k", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let c_schema = Arc::new(Schema::new(vec![
        Field::new("c_k", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("cv", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let mut sources = Vec::new();
    for (label, schema, keys) in [
        ("a", a_schema.clone(), "k"),
        ("b", b_schema.clone(), "b_k"),
        ("c", c_schema.clone(), "c_k"),
    ] {
        let table = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_{tag}_{label}_{suffix}"),
                    table_path(&dir, label),
                    schema,
                )
                .with_primary_keys(vec![keys.to_string()])
                .with_cdc_column("op"),
            )
            .await
            .unwrap();
        sources.push(table);
    }
    ChainSources {
        dir,
        a: sources[0].clone(),
        b: sources[1].clone(),
        c: sources[2].clone(),
        a_schema,
        b_schema,
        c_schema,
    }
}

fn chain_ints(values: &[i64]) -> Arc<dyn arrow::array::Array> {
    Arc::new(Int64Array::from_iter_values(values.iter().copied()))
}

fn chain_ops(values: &[&str]) -> Arc<dyn arrow::array::Array> {
    Arc::new(StringArray::from_iter_values(values.iter().copied()))
}

/// The `(av, bv, cv)` rows of a chain MV ordered for comparison.
async fn read_chain_rows(
    runtime: &IvmRuntime,
    mv: &IvmTable,
    columns: &[&str],
) -> Vec<(Option<i64>, Option<i64>, Option<i64>)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let order = columns
        .iter()
        .map(|column| format!("{column} nulls last"))
        .collect::<Vec<_>>()
        .join(", ");
    let batches = context
        .sql(&format!(
            "select {} from mv order by {order}",
            columns.join(", ")
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    triple_rows(&batches)
}

/// The full recompute of a chain statement over the current source rows.
async fn full_chain_rows(
    runtime: &IvmRuntime,
    a: &IvmTable,
    b: &IvmTable,
    c: &IvmTable,
    sql: &str,
) -> Vec<(Option<i64>, Option<i64>, Option<i64>)> {
    let context = SessionContext::new();
    for (name, table) in [("a", a), ("b", b), ("c", c)] {
        context
            .register_table(name, Arc::new(runtime.table_provider(table)))
            .unwrap();
    }
    let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
    triple_rows(&batches)
}

fn triple_rows(batches: &[RecordBatch]) -> Vec<(Option<i64>, Option<i64>, Option<i64>)> {
    let mut rows = Vec::new();
    for batch in batches {
        for index in 0..batch.num_rows() {
            let value = |column: usize| {
                let array = batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (!array.is_null(index)).then(|| array.value(index))
            };
            rows.push((value(0), value(1), value(2)));
        }
    }
    rows
}

/// A computed select list over a unique lookup chain is materialized as a
/// derived join step, then the outer projection computes over that step.
#[test_log::test(tokio::test)]
async fn a_computed_unique_chain_output_uses_a_derived_join() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let sources = chain_sources(&runtime, "cu").await;
    let ChainSources {
        dir,
        a,
        b,
        c,
        a_schema,
        b_schema,
        c_schema,
    } = &sources;
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cu_mv_{}", uuid::Uuid::new_v4().simple()),
                table_path(dir, "mv"),
                target_schema,
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k, a.av + b.bv + c.cv AS total \
         FROM {} a LEFT JOIN {} b ON b.b_k = a.k \
         LEFT JOIN {} c ON c.c_k = b.b_k",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );
    let reference = "select a.k, a.av + b.bv + c.cv as total \
         from a left join b on b.b_k = a.k left join c on c.c_k = b.b_k \
         order by a.k";

    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![
                chain_ints(&[1, 2]),
                chain_ints(&[100, 200]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                chain_ints(&[1, 2]),
                chain_ints(&[1, 2]),
                chain_ints(&[5, 6]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                chain_ints(&[1, 2]),
                chain_ints(&[1, 2]),
                chain_ints(&[7, 8]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let context = SessionContext::new();
    for (name, table) in [("a", &a), ("b", &b), ("c", &c)] {
        context
            .register_table(name, Arc::new(runtime.table_provider(table)))
            .unwrap();
    }
    context
        .register_table("mv", Arc::new(runtime.table_provider(&mv)))
        .unwrap();
    let expected = context
        .sql(reference)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let actual = context
        .sql(&format!(
            "select k, total from mv where \"{IVM_ROW_KINDS_COLUMN}\" = 'insert' order by k"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let expected = expected
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(row),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(row),
                )
            })
        })
        .collect::<Vec<_>>();
    let actual = actual
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(row),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(row),
                )
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
}

/// A chain whose outermost step is a RIGHT JOIN: the left side (the inner
/// LEFT JOIN) is materialized as a derived step and the outer join reads it
/// as a keyed source, so the whole chain stays incremental.
#[test_log::test(tokio::test)]
async fn a_chain_with_a_right_step_materializes_its_left_side() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let sources = chain_sources(&runtime, "cr").await;
    let ChainSources {
        dir: _dir,
        a,
        b,
        c,
        a_schema,
        b_schema,
        c_schema,
    } = &sources;

    let step_schema = lakesoul_ivm::wide_left_join_view_schema_with_identity(
        b_schema,
        c_schema,
        &["b_k".to_string()],
        &["c_k".to_string()],
        &["k".to_string()],
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "bv".to_string(),
                name: "bv".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "cv".to_string(),
                name: "cv".to_string(),
            },
        ],
    )
    .unwrap();
    let step_keys = {
        let mut keys =
            lakesoul_ivm::keyed_join_output_primary_keys(&["b_k".to_string()], &[]);
        keys.push(lakesoul_ivm::IVM_PAIR_IDENTITY_COLUMN.to_string());
        keys
    };
    let target_schema = lakesoul_ivm::wide_outer_join_view_schema_for(
        a_schema,
        &step_schema,
        &["k".to_string()],
        &step_keys,
        &["k".to_string()],
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "av".to_string(),
                name: "av".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "bv".to_string(),
                name: "bv".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "cv".to_string(),
                name: "cv".to_string(),
            },
        ],
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cr_mv_{}", uuid::Uuid::new_v4().simple()),
                table_path(&sources.dir, "mv"),
                target_schema,
            )
            .with_primary_keys(lakesoul_ivm::keyed_join_output_primary_keys(
                &["k".to_string()],
                &step_keys,
            )),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.av, x.bv, x.cv \
         FROM (SELECT b.bv, c.cv, b.k FROM {} b LEFT JOIN {} c ON c.k = b.k) x \
         RIGHT JOIN {} a ON a.k = x.k",
        mv.table_name, b.table_name, c.table_name, a.table_name
    );
    let reference = "select a.av, x.bv, x.cv from (\
         select b.bv, c.cv, b.k from b left join c on c.k = b.k) x \
         right join a on a.k = x.k order by a.av nulls last, x.bv nulls last, x.cv nulls last";

    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![
                chain_ints(&[1, 2]),
                chain_ints(&[100, 200]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                chain_ints(&[10, 12]),
                chain_ints(&[1, 7]),
                chain_ints(&[70, 90]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                chain_ints(&[20]),
                chain_ints(&[1]),
                chain_ints(&[5]),
                chain_ops(&["insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert!(derived_right_view(runtime, &mv).await.is_some());
    assert_eq!(
        read_chain_rows(runtime, &mv, &["av", "bv", "cv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );

    // Deleting the matched right row keeps the inner left rows with a NULL
    // payload; the outer step sees the same rows with cv cleared.
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                chain_ints(&[20]),
                chain_ints(&[1]),
                chain_ints(&[5]),
                chain_ops(&["delete"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["av", "bv", "cv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );

    // Deleting an inner left row removes its pair from the outer step too.
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                chain_ints(&[12]),
                chain_ints(&[7]),
                chain_ints(&[90]),
                chain_ops(&["delete"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["av", "bv", "cv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );
}

/// The same outermost RIGHT JOIN without a subquery around the inner join:
/// the chain's left side is materialized directly from the join tree.
#[test_log::test(tokio::test)]
async fn a_plain_chain_with_a_right_step_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let sources = chain_sources(&runtime, "pr").await;
    let ChainSources {
        dir: _dir,
        a,
        b,
        c,
        a_schema,
        b_schema,
        c_schema,
    } = &sources;

    let step_schema = lakesoul_ivm::wide_left_join_view_schema_with_identity(
        a_schema,
        b_schema,
        &["k".to_string()],
        &["b_k".to_string()],
        &["k".to_string()],
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "av".to_string(),
                name: "av".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "bv".to_string(),
                name: "bv".to_string(),
            },
        ],
    )
    .unwrap();
    let step_keys = {
        let mut keys =
            lakesoul_ivm::keyed_join_output_primary_keys(&["k".to_string()], &[]);
        keys.push(lakesoul_ivm::IVM_PAIR_IDENTITY_COLUMN.to_string());
        keys
    };
    let target_schema = lakesoul_ivm::wide_outer_join_view_schema_for(
        c_schema,
        &step_schema,
        &["c_k".to_string()],
        &step_keys,
        &["k".to_string()],
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "cv".to_string(),
                name: "cv".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "av".to_string(),
                name: "av".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "bv".to_string(),
                name: "bv".to_string(),
            },
        ],
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_pr_mv_{}", uuid::Uuid::new_v4().simple()),
                table_path(&sources.dir, "mv"),
                target_schema,
            )
            .with_primary_keys(lakesoul_ivm::keyed_join_output_primary_keys(
                &["c_k".to_string()],
                &step_keys,
            )),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT c.cv, a.av, b.bv FROM {} a LEFT JOIN {} b ON b.k = a.k \
         RIGHT JOIN {} c ON c.k = b.k",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );
    let reference = "select c.cv, a.av, b.bv from a left join b on b.k = a.k \
         right join c on c.k = b.k order by c.cv nulls last, a.av nulls last, b.bv nulls last";

    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![
                chain_ints(&[1, 2]),
                chain_ints(&[100, 200]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                chain_ints(&[10, 12]),
                chain_ints(&[1, 7]),
                chain_ints(&[70, 90]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                chain_ints(&[20, 21]),
                chain_ints(&[1, 3]),
                chain_ints(&[5, 6]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["cv", "av", "bv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );

    // `a`'s row for `k = 2` matches no `b` row, so the step keeps it with a
    // NULL payload; the RIGHT join still preserves every `c` row.
    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![chain_ints(&[2]), chain_ints(&[200]), chain_ops(&["delete"])],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["cv", "av", "bv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );
}

/// A chain whose outermost step is a FULL JOIN: the step's own rows may be
/// unmatched by the chain's other sources and still appear.
#[test_log::test(tokio::test)]
async fn a_chain_with_a_full_step_keeps_unmatched_step_rows() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let sources = chain_sources(&runtime, "cf").await;
    let ChainSources {
        dir: _dir,
        a,
        b,
        c,
        a_schema,
        b_schema,
        c_schema,
    } = &sources;

    let step_schema = lakesoul_ivm::wide_left_join_view_schema_with_identity(
        b_schema,
        c_schema,
        &["b_k".to_string()],
        &["c_k".to_string()],
        &["k".to_string()],
        &[
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Left,
                column: "bv".to_string(),
                name: "bv".to_string(),
            },
            lakesoul_ivm::JoinOutputColumn {
                side: lakesoul_ivm::JoinSide::Right,
                column: "cv".to_string(),
                name: "cv".to_string(),
            },
        ],
    )
    .unwrap();
    let step_keys = {
        let mut keys =
            lakesoul_ivm::keyed_join_output_primary_keys(&["b_k".to_string()], &[]);
        keys.push(lakesoul_ivm::IVM_PAIR_IDENTITY_COLUMN.to_string());
        keys
    };
    let target_schema = lakesoul_ivm::nullable_join_key_schema(
        &lakesoul_ivm::wide_outer_join_view_schema_for(
            &step_schema,
            a_schema,
            &step_keys,
            &["k".to_string()],
            &["k".to_string()],
            &[
                lakesoul_ivm::JoinOutputColumn {
                    side: lakesoul_ivm::JoinSide::Left,
                    column: "bv".to_string(),
                    name: "bv".to_string(),
                },
                lakesoul_ivm::JoinOutputColumn {
                    side: lakesoul_ivm::JoinSide::Left,
                    column: "cv".to_string(),
                    name: "cv".to_string(),
                },
                lakesoul_ivm::JoinOutputColumn {
                    side: lakesoul_ivm::JoinSide::Right,
                    column: "av".to_string(),
                    name: "av".to_string(),
                },
            ],
        )
        .unwrap(),
        1,
    );
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cf_mv_{}", uuid::Uuid::new_v4().simple()),
                table_path(&sources.dir, "mv"),
                target_schema,
            )
            .with_primary_keys(lakesoul_ivm::keyed_join_output_primary_keys(
                &step_keys,
                &["k".to_string()],
            )),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT x.bv, x.cv, a.av \
         FROM (SELECT b.bv, c.cv, b.k FROM {} b LEFT JOIN {} c ON c.k = b.k) x \
         FULL JOIN {} a ON a.k = x.k",
        mv.table_name, b.table_name, c.table_name, a.table_name
    );
    let reference = "select x.bv, x.cv, a.av from (\
         select b.bv, c.cv, b.k from b left join c on c.k = b.k) x \
         full join a on a.k = x.k order by x.bv nulls last, x.cv nulls last, a.av nulls last";

    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![
                chain_ints(&[1, 2]),
                chain_ints(&[100, 200]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                chain_ints(&[10, 12]),
                chain_ints(&[1, 7]),
                chain_ints(&[70, 90]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                chain_ints(&[20]),
                chain_ints(&[1]),
                chain_ints(&[5]),
                chain_ops(&["insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["bv", "cv", "av"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );

    // The step row for `b_k = 12` matches no `a` row and still appears.
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                chain_ints(&[10]),
                chain_ints(&[1]),
                chain_ints(&[70]),
                chain_ops(&["delete"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["bv", "cv", "av"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );
}

/// A plain left-deep chain whose first step is a FULL JOIN: the step's
/// unmatched rows of both sides flow through the rest of the chain.
#[test_log::test(tokio::test)]
async fn a_chain_with_an_inner_full_step_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let sources = chain_sources(&runtime, "if").await;
    let ChainSources {
        dir: _dir,
        a,
        b,
        c,
        a_schema,
        b_schema,
        c_schema,
    } = &sources;

    let target_schema = Arc::new(Schema::new(vec![
        // The outer join keys on the full-join step's padded right key
        // (`b.k`), which is NULL when the left side is unmatched, so the
        // step materializes it as its own nullable column.
        Field::new("__ivm_right_key_k", DataType::Int64, true),
        Field::new("av", DataType::Int64, true),
        Field::new("bv", DataType::Int64, true),
        Field::new("cv", DataType::Int64, true),
        Field::new("__left_pk___ivm_pair_id", DataType::Utf8, true),
        Field::new("__right_pk_c_k", DataType::Int64, true),
        Field::new(lakesoul_ivm::IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(lakesoul_ivm::IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_if_mv_{}", uuid::Uuid::new_v4().simple()),
                table_path(&sources.dir, "mv"),
                target_schema,
            )
            .with_primary_keys(lakesoul_ivm::keyed_join_output_primary_keys(
                &[lakesoul_ivm::IVM_PAIR_IDENTITY_COLUMN.to_string()],
                &["c_k".to_string()],
            )),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.av, b.bv, c.cv FROM {} a FULL JOIN {} b ON b.k = a.k \
         LEFT JOIN {} c ON c.k = b.k",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );
    let reference = "select a.av, b.bv, c.cv from a full join b on b.k = a.k \
         left join c on c.k = b.k order by a.av nulls last, b.bv nulls last, c.cv nulls last";

    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![
                chain_ints(&[1, 2]),
                chain_ints(&[100, 200]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                chain_ints(&[10, 12]),
                chain_ints(&[1, 7]),
                chain_ints(&[70, 90]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                chain_ints(&[20]),
                chain_ints(&[1]),
                chain_ints(&[5]),
                chain_ops(&["insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["av", "bv", "cv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );

    // The unmatched `b` row leaves the step with a NULL `av` and still shows.
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                chain_ints(&[12]),
                chain_ints(&[7]),
                chain_ints(&[90]),
                chain_ops(&["delete"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["av", "bv", "cv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );
}

/// A plain left-deep chain whose first step is a RIGHT JOIN: the step itself
/// is materialized and the rest of the chain reads it as a keyed source.
#[test_log::test(tokio::test)]
async fn a_chain_with_an_inner_right_step_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let sources = chain_sources(&runtime, "ir").await;
    let ChainSources {
        dir: _dir,
        a,
        b,
        c,
        a_schema,
        b_schema,
        c_schema,
    } = &sources;

    // The outer join reads the materialized right-join step as a keyed
    // source: its payloads (`bv`, `av`) and the aliased primary keys make up
    // the MV, whose key is the pair of both sides' keys.
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bv", DataType::Int64, true),
        Field::new("av", DataType::Int64, true),
        Field::new("cv", DataType::Int64, true),
        Field::new("__left_pk_b_k", DataType::Int64, true),
        Field::new("__right_pk_c_k", DataType::Int64, true),
        Field::new(lakesoul_ivm::IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(lakesoul_ivm::IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ir_mv_{}", uuid::Uuid::new_v4().simple()),
                table_path(&sources.dir, "mv"),
                target_schema,
            )
            .with_primary_keys(lakesoul_ivm::keyed_join_output_primary_keys(
                &["b_k".to_string()],
                &["c_k".to_string()],
            )),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT b.bv, a.av, c.cv FROM {} a RIGHT JOIN {} b ON b.k = a.k \
         LEFT JOIN {} c ON c.k = b.k",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );
    let reference = "select b.bv, a.av, c.cv from a right join b on b.k = a.k \
         left join c on c.k = b.k order by b.bv nulls last, a.av nulls last, c.cv nulls last";

    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![
                chain_ints(&[1, 2]),
                chain_ints(&[100, 200]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                chain_ints(&[10, 12]),
                chain_ints(&[1, 7]),
                chain_ints(&[70, 90]),
                chain_ops(&["insert", "insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                chain_ints(&[20]),
                chain_ints(&[1]),
                chain_ints(&[5]),
                chain_ops(&["insert"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["bv", "av", "cv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );

    // Deleting the preserved side's row keeps the step row with a NULL `av`;
    // the outer step still matches it on the key.
    a.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            a_schema.clone(),
            vec![chain_ints(&[1]), chain_ints(&[100]), chain_ops(&["delete"])],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["bv", "av", "cv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );

    // Deleting the last right row removes the step row and the outer row.
    c.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            c_schema.clone(),
            vec![
                chain_ints(&[20]),
                chain_ints(&[1]),
                chain_ints(&[5]),
                chain_ops(&["delete"]),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_rows(runtime, &mv, &["bv", "av", "cv"]).await,
        full_chain_rows(runtime, a, b, c, reference).await
    );
}

/// A subquery that only orders its rows contributes the same multiset: the
/// operator below it reads through the sort.
#[test_log::test(tokio::test)]
async fn an_ordered_subquery_is_read_through() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = create_source(&runtime, &dir, &format!("ivm_ord_src_{suffix}")).await;
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ord_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&source_schema(), &["g".to_string()], Some("v"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[
                (1, "a", 10, "insert"),
                (2, "a", 4, "insert"),
                (3, "b", 7, "insert"),
            ]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO ivm_ord_mv_{suffix} \
         SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v \
         FROM (SELECT g, v FROM ivm_ord_src_{suffix} ORDER BY v DESC) x GROUP BY g"
    );
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let runtime = executor.runtime();
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("a".to_string(), 14), ("b".to_string(), 7)]
    );

    // An update and a delete flow through the ordered subquery.
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(2, "a", 11, "insert"), (3, "b", 7, "delete")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_sum_mv(runtime, &mv).await, vec![("a".to_string(), 21)]);
}

/// A `ORDER BY ... LIMIT` subquery materialized as a derived step: the outer
/// aggregate reads the step's current top-k rows.
#[test_log::test(tokio::test)]
async fn a_top_k_subquery_is_materialized_as_a_step() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = create_source(&runtime, &dir, &format!("ivm_topk_src_{suffix}")).await;
    let step_schema = top_k_mv_schema_for(
        &source_schema(),
        &["k".to_string()],
        &["k", "g", "v"].map(String::from),
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_topk_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(
                    &step_schema,
                    &["k".to_string(), "g".to_string()],
                    Some("v"),
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string(), "g".to_string()]),
        )
        .await
        .unwrap();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[
                (1, "a", 10, "insert"),
                (2, "a", 4, "insert"),
                (3, "b", 7, "insert"),
            ]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO ivm_topk_mv_{suffix} \
         SELECT k, g, SUM(v) AS sum_v, COUNT(*) AS count_v \
         FROM (SELECT k, g, v FROM ivm_topk_src_{suffix} ORDER BY v DESC LIMIT 2) x \
         GROUP BY k, g"
    );
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let runtime = executor.runtime();
    assert_eq!(
        read_key_sums(runtime, &mv).await,
        vec![(1, "a".to_string(), 10), (3, "b".to_string(), 7)]
    );

    // A row enters the top-k and another leaves it.
    source
        .append_batch(runtime.client(), source_batch(&[(2, "a", 20, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_key_sums(runtime, &mv).await,
        vec![(1, "a".to_string(), 10), (2, "a".to_string(), 20)]
    );
}

/// The `(k, g, sum_v)` rows of a sum/count MV ordered by `k`.
async fn read_key_sums(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select k, g, sum_v from mv order by k")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let groups = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                keys.value(row),
                groups.value(row).to_string(),
                sums.value(row),
            ));
        }
    }
    rows
}

/// The full recompute of `SUM(v)` per `g` over the fact table.
async fn full_group_sum(runtime: &IvmRuntime, fact: &IvmTable) -> Vec<(String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("f", Arc::new(runtime.table_provider(fact)))
        .unwrap();
    let batches = context
        .sql(
            "select g, sum(v) as sum_v from f where op <> 'delete' \
             group by g order by g",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((groups.value(row).to_string(), sums.value(row)));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn a_sum_count_step_makes_aggregate_over_aggregate_maintainable() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der4_f_{suffix}")).await;
    let inner =
        sum_count_mv_schema_for(&source_schema(), &["g".to_string()], Some("v")).unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der4_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&inner, &["g".to_string()], Some("sum_v"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(sum_v) AS sum_v, COUNT(*) AS count_v \
         FROM (SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM {} GROUP BY g) t \
         GROUP BY g",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 20, "insert"),
            (3, "b", 5, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_step_view(runtime, &mv)
        .await
        .expect("the inner aggregate is a derived step");
    let step_table = runtime.open_table_by_id(&step).await.unwrap();
    assert_eq!(
        step_table.table_name,
        format!("{}__ivm_step0", mv.table_name)
    );
    // The sum of the per-group sums is the total.
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_group_sum(runtime, &fact).await
    );

    // Incremental: a delete and an update on the fact table.
    fact.append_batch(
        runtime.client(),
        source_batch(&[(3, "b", 5, "delete"), (2, "a", 100, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        Some(step.as_str()),
        "an unchanged definition reuses the step"
    );
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_group_sum(runtime, &fact).await
    );
}

#[test_log::test(tokio::test)]
async fn a_sum_count_step_makes_top_k_over_aggregate_maintainable() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der5_f_{suffix}")).await;
    let inner =
        sum_count_mv_schema_for(&source_schema(), &["g".to_string()], Some("v")).unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der5_mv_{suffix}"),
                table_path(&dir, "mv"),
                lakesoul_ivm::top_k_mv_schema_for(
                    &inner,
                    &["g".to_string()],
                    &["g".to_string(), "sum_v".to_string()],
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT g, sum_v \
         FROM (SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v FROM {} GROUP BY g) t \
         ORDER BY sum_v DESC LIMIT 2",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "b", 30, "insert"),
            (3, "c", 20, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_step_view(runtime, &mv)
        .await
        .expect("the inner aggregate is a derived step");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_top_groups(runtime, &fact).await
    );

    // A new group takes the top spot; the boundary group leaves.
    fact.append_batch(runtime.client(), source_batch(&[(4, "d", 100, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_top_groups(runtime, &fact).await
    );
}

/// The full recompute of the global top two groups.
async fn full_top_groups(runtime: &IvmRuntime, fact: &IvmTable) -> Vec<(String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("f", Arc::new(runtime.table_provider(fact)))
        .unwrap();
    let batches = context
        .sql(
            "select g, sum(v) as sum_v from f where op <> 'delete' \
             group by g order by sum_v desc, g limit 2",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((groups.value(row).to_string(), sums.value(row)));
        }
    }
    rows.sort();
    rows
}

/// The logical `g -> value` rows of a value-count MV.
async fn read_value_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select g, value from mv order by g")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((groups.value(row).to_string(), values.value(row)));
        }
    }
    rows
}

/// The full recompute of `MIN(v)` per `g`.
async fn full_min(runtime: &IvmRuntime, fact: &IvmTable) -> Vec<(String, i64)> {
    full_single_value(runtime, fact, "min(v)").await
}

/// The full recompute of `COUNT(DISTINCT v)` per `g`.
async fn full_distinct(runtime: &IvmRuntime, fact: &IvmTable) -> Vec<(String, i64)> {
    full_single_value(runtime, fact, "count(distinct v)").await
}

async fn full_single_value(
    runtime: &IvmRuntime,
    fact: &IvmTable,
    expression: &str,
) -> Vec<(String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("f", Arc::new(runtime.table_provider(fact)))
        .unwrap();
    let batches = context
        .sql(&format!(
            "select g, {expression} as value from f where op <> 'delete' \
             group by g order by g"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((groups.value(row).to_string(), values.value(row)));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn a_min_max_step_makes_min_over_min_maintainable() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der6_f_{suffix}")).await;
    let step_schema = lakesoul_ivm::min_max_mv_schema_for(
        &source_schema(),
        &["g".to_string()],
        "v",
        lakesoul_ivm::MinMaxKind::Min,
    )
    .unwrap();
    let mut mv_options = IvmTableOptions::new(
        format!("ivm_der6_mv_{suffix}"),
        table_path(&dir, "mv"),
        lakesoul_ivm::min_max_mv_schema_for(
            &step_schema,
            &["g".to_string()],
            "value",
            lakesoul_ivm::MinMaxKind::Min,
        )
        .unwrap(),
    )
    .with_primary_keys(vec!["g".to_string()]);
    mv_options.hash_bucket_num = "8".to_string();
    let mv = runtime.create_table(mv_options).await.unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    // The step is a MIN aggregate with its own value-count state table.
    let statement = format!(
        "INSERT INTO {} SELECT g, MIN(value) AS value \
         FROM (SELECT g, MIN(v) AS value FROM {} GROUP BY g) t GROUP BY g",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 20, "insert"),
            (3, "b", 5, "insert"),
            (4, "a", 30, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_step_view(runtime, &mv)
        .await
        .expect("the inner MIN is a derived step");
    let step_states = runtime.list_states(&step).await.unwrap();
    assert!(
        step_states
            .iter()
            .any(|state| state.role.role_name() == "state"),
        "the MIN step keeps a value-count state: {step_states:?}"
    );
    for state in step_states {
        let table = runtime.open_table_by_id(&state.table_id).await.unwrap();
        assert_eq!(
            table.hash_bucket_num,
            "8",
            "MIN step state {} must inherit the target bucket count",
            state.role.role_name()
        );
    }
    assert_eq!(
        read_value_mv(runtime, &mv).await,
        full_min(runtime, &fact).await
    );

    // Deleting the current minimum moves the group's minimum through the
    // step's state table.
    fact.append_batch(runtime.client(), source_batch(&[(1, "a", 10, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_value_mv(runtime, &mv).await,
        full_min(runtime, &fact).await
    );

    // A new lower value wins again; the step is reused.
    fact.append_batch(runtime.client(), source_batch(&[(5, "a", 7, "insert")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
    assert_eq!(
        read_value_mv(runtime, &mv).await,
        full_min(runtime, &fact).await
    );
}

/// The full recompute of the `ROW_NUMBER()` sum per `g`.
async fn full_window_sum(runtime: &IvmRuntime, fact: &IvmTable) -> Vec<(String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("f", Arc::new(runtime.table_provider(fact)))
        .unwrap();
    let batches = context
        .sql(
            "select g, sum(cast(rn as bigint)) as sum_v from (\
             select k, g, row_number() over (partition by g order by v, k) as rn \
             from f where op <> 'delete') t group by g order by g",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((groups.value(row).to_string(), sums.value(row)));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn a_window_step_makes_an_aggregate_over_it_maintainable() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der8_f_{suffix}")).await;
    let step_schema = lakesoul_ivm::window_ranking_mv_schema_for(
        &source_schema(),
        &["g".to_string()],
        &["k".to_string()],
        lakesoul_ivm::WindowFunction::RowNumber,
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der8_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(
                    &step_schema,
                    &["g".to_string()],
                    Some("row_number"),
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    // The step is a ranking window over the fact table.
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(rn) AS sum_v, COUNT(*) AS count_v \
         FROM (SELECT k, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v, k) AS rn \
         FROM {}) t GROUP BY g",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 20, "insert"),
            (3, "b", 5, "insert"),
            (4, "a", 30, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_step_view(runtime, &mv)
        .await
        .expect("the inner window is a derived step");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_window_sum(runtime, &fact).await
    );

    // A new row re-ranks its partition and the step maintains the ranks.
    fact.append_batch(runtime.client(), source_batch(&[(5, "a", 15, "insert")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_window_sum(runtime, &fact).await
    );

    // Deleting a row re-ranks again; the step is reused.
    fact.append_batch(runtime.client(), source_batch(&[(2, "a", 20, "delete")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_window_sum(runtime, &fact).await
    );
}

#[test_log::test(tokio::test)]
async fn a_distinct_step_makes_an_aggregate_over_it_maintainable() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der7_f_{suffix}")).await;
    let step_schema = lakesoul_ivm::distinct_agg_mv_schema_for(
        &source_schema(),
        &["g".to_string()],
        "v",
        lakesoul_ivm::DistinctAggKind::Count,
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der7_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&step_schema, &["g".to_string()], Some("value"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    // The step is a COUNT(DISTINCT) aggregate with its own state table.
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(dc) AS sum_v, COUNT(*) AS count_v \
         FROM (SELECT g, COUNT(DISTINCT v) AS dc FROM {} GROUP BY g) t GROUP BY g",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 10, "insert"),
            (3, "a", 20, "insert"),
            (4, "b", 5, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_step_view(runtime, &mv)
        .await
        .expect("the inner COUNT(DISTINCT) is a derived step");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_distinct(runtime, &fact).await
    );

    // A duplicate does not change the distinct count.
    fact.append_batch(runtime.client(), source_batch(&[(5, "a", 10, "insert")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_distinct(runtime, &fact).await
    );

    // Deleting the only `20` lowers the count; the step is reused.
    fact.append_batch(runtime.client(), source_batch(&[(3, "a", 20, "delete")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_distinct(runtime, &fact).await
    );
}

/// The full recompute of `SUM(v)` per `g` over the union of two sources.
async fn full_union_sum(
    runtime: &IvmRuntime,
    first: &IvmTable,
    second: &IvmTable,
) -> Vec<(String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("f0", Arc::new(runtime.table_provider(first)))
        .unwrap();
    context
        .register_table("f1", Arc::new(runtime.table_provider(second)))
        .unwrap();
    let batches = context
        .sql(
            "select g, sum(v) as sum_v from (\
             select k, g, v from f0 where op <> 'delete' \
             union all select k, g, v from f1 where op <> 'delete') t \
             group by g order by g",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((groups.value(row).to_string(), sums.value(row)));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn a_union_step_makes_an_aggregate_over_it_maintainable() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let first = create_source(&runtime, &dir, &format!("ivm_der9_a_{suffix}")).await;
    let second = create_source(&runtime, &dir, &format!("ivm_der9_b_{suffix}")).await;
    let output = lakesoul_ivm::union_output_schema_for(
        &source_schema(),
        &["k".to_string(), "g".to_string(), "v".to_string()],
        &[],
    )
    .unwrap();
    let step_schema = lakesoul_ivm::union_all_mv_schema_for(&output).unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der9_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&step_schema, &["g".to_string()], Some("v"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    // The step is the union of the two keyed sources.
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(v) AS sum_v, COUNT(*) AS count_v \
         FROM (SELECT k, g, v FROM {} UNION ALL SELECT k, g, v FROM {}) t GROUP BY g",
        mv.table_name, first.table_name, second.table_name
    );
    first
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 10, "insert"), (2, "b", 5, "insert")]),
        )
        .await
        .unwrap();
    second
        .append_batch(
            runtime.client(),
            source_batch(&[(3, "a", 20, "insert"), (4, "c", 7, "insert")]),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_step_view(runtime, &mv)
        .await
        .expect("the union is a derived step");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_union_sum(runtime, &first, &second).await
    );

    // A delete in one branch flows through the union step.
    first
        .append_batch(runtime.client(), source_batch(&[(1, "a", 10, "delete")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_union_sum(runtime, &first, &second).await
    );

    // An insert in the other branch; the step is reused.
    second
        .append_batch(runtime.client(), source_batch(&[(5, "a", 15, "insert")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_union_sum(runtime, &first, &second).await
    );

    // An update and a delete in the same window: the union step must keep the
    // update's old image for the aggregate's changelog subtraction.
    first
        .append_batch(runtime.client(), source_batch(&[(2, "b", 6, "insert")]))
        .await
        .unwrap();
    second
        .append_batch(runtime.client(), source_batch(&[(4, "c", 7, "delete")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_union_sum(runtime, &first, &second).await
    );
}

#[test_log::test(tokio::test)]
async fn a_mixed_aggregate_step_makes_aggregate_over_aggregate_maintainable() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der11_f_{suffix}")).await;
    // The step is a mixed aggregate (`SUM(v)` and `MIN(v)`) over the fact.
    let step_schema = lakesoul_ivm::multi_agg_mv_schema_for(
        &source_schema(),
        &["g".to_string()],
        &[],
        &[
            ("sum_v".to_string(), DataType::Int64),
            ("min_v".to_string(), DataType::Int64),
        ],
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der11_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&step_schema, &["g".to_string()], Some("sum_v"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(s) AS sum_v, COUNT(*) AS count_v \
         FROM (SELECT g, SUM(v) AS s, MIN(v) AS mn FROM {} GROUP BY g) t GROUP BY g",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 20, "insert"),
            (3, "b", 5, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_step_view(runtime, &mv)
        .await
        .expect("the inner mixed aggregate is a derived step");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_group_sum(runtime, &fact).await
    );

    // Deleting the group minimum changes the step's MIN and the outer sum.
    fact.append_batch(runtime.client(), source_batch(&[(3, "b", 5, "delete")]))
        .await
        .unwrap();
    fact.append_batch(runtime.client(), source_batch(&[(4, "b", 7, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_group_sum(runtime, &fact).await
    );

    // The step is reused.
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        full_group_sum(runtime, &fact).await
    );
}

/// The full recompute of `SUM(rn)` and `SUM(cnt)` per `g` for the two-clause
/// window chain below.
async fn full_multi_window_sum(
    runtime: &IvmRuntime,
    fact: &IvmTable,
) -> Vec<(String, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("f", Arc::new(runtime.table_provider(fact)))
        .unwrap();
    let batches = context
        .sql(
            "select g, sum(cast(rn as bigint)) as sum_rn, sum(cnt) as sum_cnt from (\
             select k, g, row_number() over (partition by g order by v, k) as rn, \
                    sum(v) over (partition by v) as cnt \
             from f where op <> 'delete') t group by g order by g",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                groups.value(row).to_string(),
                sums.value(row),
                counts.value(row),
            ));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn a_multi_window_step_makes_an_aggregate_over_it_maintainable() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der12_f_{suffix}")).await;
    // The step is a two-clause window chain; its MV keeps the source key, the
    // partition-key values and the window columns, in the analyzer's order
    // (the top clause first).
    let groups = vec![
        lakesoul_ivm::WindowGroupSpec {
            partition_keys: vec!["v".to_string()],
            order_keys: Vec::new(),
            order_by: Vec::new(),
            columns: vec![lakesoul_ivm::WindowColumn {
                function: lakesoul_ivm::WindowFunction::Sum,
                value_column: Some("v".to_string()),
                window_args: None,
                window_filter: None,
                ignore_nulls: false,
                window_frame: None,
                column: "sum_v".to_string(),
            }],
        },
        lakesoul_ivm::WindowGroupSpec {
            partition_keys: vec!["g".to_string()],
            order_keys: vec!["v".to_string()],
            order_by: Vec::new(),
            columns: vec![lakesoul_ivm::WindowColumn {
                function: lakesoul_ivm::WindowFunction::RowNumber,
                value_column: None,
                window_args: None,
                window_filter: None,
                ignore_nulls: false,
                window_frame: None,
                column: "row_number".to_string(),
            }],
        },
    ];
    let step_schema = lakesoul_ivm::multi_window_mv_schema_for(
        &source_schema(),
        &["k".to_string()],
        &groups,
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der12_mv_{suffix}"),
                table_path(&dir, "mv"),
                lakesoul_ivm::multi_agg_mv_schema_for(
                    &step_schema,
                    &["g".to_string()],
                    &[],
                    &[
                        // The arguments resolve to the step's materialized
                        // columns, so the result types come from them.
                        ("sum_row_number".to_string(), DataType::Int64),
                        ("sum_sum_v".to_string(), DataType::Int64),
                    ],
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(rn) AS sum_rn, SUM(cnt) AS sum_cnt \
         FROM (SELECT k, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v, k) AS rn, \
                      SUM(v) OVER (PARTITION BY v) AS cnt \
               FROM {}) t GROUP BY g",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 10, "insert"),
            (3, "b", 20, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_step_view(runtime, &mv)
        .await
        .expect("the window chain is a derived step");
    assert_eq!(
        read_multi_window_mv(runtime, &mv).await,
        full_multi_window_sum(runtime, &fact).await
    );

    // A new row re-ranks its partition and joins the other partition's sum.
    fact.append_batch(runtime.client(), source_batch(&[(4, "b", 10, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_multi_window_mv(runtime, &mv).await,
        full_multi_window_sum(runtime, &fact).await
    );

    // Deleting a row re-ranks again; the step is reused.
    fact.append_batch(runtime.client(), source_batch(&[(3, "b", 20, "delete")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        Some(step.as_str())
    );
    assert_eq!(
        read_multi_window_mv(runtime, &mv).await,
        full_multi_window_sum(runtime, &fact).await
    );
}

/// The `g, sum_rn, sum_cnt` rows of the target MV.
async fn read_multi_window_mv(
    runtime: &IvmRuntime,
    mv: &IvmTable,
) -> Vec<(String, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select g, sum_row_number, sum_sum_v from mv order by g")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                groups.value(row).to_string(),
                sums.value(row),
                counts.value(row),
            ));
        }
    }
    rows
}

/// The `(first, second)` rows of a query ordered by the first column.
async fn read_pair_rows(
    runtime: &IvmRuntime,
    table: &IvmTable,
    select: &str,
) -> Vec<(String, i64)> {
    let context = SessionContext::new();
    context
        .register_table(
            table.table_name.as_str(),
            Arc::new(runtime.table_provider(table)),
        )
        .unwrap();
    let batches = context.sql(select).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push((
                arrow::util::display::array_value_to_string(batch.column(0), row)
                    .unwrap(),
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(row),
            ));
        }
    }
    rows.sort();
    rows
}

/// A top-k over a **MIN** step with its own value-count state table.
#[test_log::test(tokio::test)]
async fn a_top_k_over_a_min_step_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der10_f_{suffix}")).await;
    let step_schema = lakesoul_ivm::min_max_mv_schema_for(
        &source_schema(),
        &["g".to_string()],
        "v",
        lakesoul_ivm::MinMaxKind::Min,
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der10_mv_{suffix}"),
                table_path(&dir, "mv"),
                lakesoul_ivm::top_k_mv_schema_for(
                    &step_schema,
                    &["g".to_string()],
                    &["g".to_string(), "value".to_string()],
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT g, value FROM (SELECT g, MIN(v) AS value FROM {}          GROUP BY g) t ORDER BY value DESC LIMIT 2",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "b", 30, "insert"),
            (3, "c", 20, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let step = derived_step_view(runtime, &mv).await;
    assert!(step.is_some());
    let expected = format!(
        "select g, value from (select g, min(v) as value from {} where op <> 'delete'          group by g) t order by value desc, g limit 2",
        fact.table_name
    );
    assert_eq!(
        read_pair_rows(
            runtime,
            &mv,
            &format!("select g, value from {} order by g", mv.table_name)
        )
        .await,
        read_pair_rows(runtime, &fact, &expected).await
    );

    // A new group takes the top spot; the boundary group leaves it.
    fact.append_batch(runtime.client(), source_batch(&[(4, "d", 100, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        derived_step_view(runtime, &mv).await.as_deref(),
        step.as_deref()
    );
    assert_eq!(
        read_pair_rows(
            runtime,
            &mv,
            &format!("select g, value from {} order by g", mv.table_name)
        )
        .await,
        read_pair_rows(runtime, &fact, &expected).await
    );
}

/// A select-list (row) view over a derived window step: the subquery carries
/// a value window beside the rank, so the window cannot be inlined and the row
/// view reads the step.
#[test_log::test(tokio::test)]
async fn a_row_over_a_window_step_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der12_f_{suffix}")).await;
    let window_column =
        |function: WindowFunction, value: Option<&str>, name: &str| WindowColumn {
            function,
            value_column: value.map(str::to_string),
            window_args: None,
            window_filter: None,
            ignore_nulls: false,
            window_frame: None,
            column: name.to_string(),
        };
    // The step's layout: the partition key, the source primary key, the window
    // columns; the row view materializes its projection plus the source keys
    // it omits (here the partition key `g`).
    let step_schema = window_columns_mv_schema_for(
        &source_schema(),
        &["g".to_string()],
        &["k".to_string()],
        &[
            window_column(WindowFunction::Sum, Some("v"), "ws"),
            window_column(WindowFunction::RowNumber, None, "rn"),
        ],
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der12_mv_{suffix}"),
                table_path(&dir, "mv"),
                row_expr_mv_schema_for(
                    &step_schema,
                    &["k".to_string(), "ws".to_string(), "g".to_string()],
                    &[],
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, ws FROM (SELECT k, sum(v) over \
         (partition by g order by v) AS ws, row_number() over \
         (partition by g order by v) AS rn FROM {}) t WHERE rn <= 2",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 30, "insert"),
            (3, "b", 20, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let expected = format!(
        "select k, ws, g from (select k, g, v, sum(v) over \
         (partition by g order by v) as ws, row_number() over \
         (partition by g order by v) as rn from {} where op <> 'delete') t \
         where rn <= 2",
        fact.table_name
    );
    assert_eq!(
        read_key_sum_group(
            runtime,
            &mv,
            &format!("select k, ws, g from {} order by k", mv.table_name)
        )
        .await,
        read_key_sum_group(runtime, &fact, &format!("{expected} order by k")).await
    );

    // A new row changes the window boundary and the projection follows.
    fact.append_batch(runtime.client(), source_batch(&[(4, "b", 5, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_key_sum_group(
            runtime,
            &mv,
            &format!("select k, ws, g from {} order by k", mv.table_name)
        )
        .await,
        read_key_sum_group(runtime, &fact, &format!("{expected} order by k")).await
    );
}

/// The `(k, ws, g)` rows of a row-over-window MV, ordered by `k`.
async fn read_key_sum_group(
    runtime: &IvmRuntime,
    table: &IvmTable,
    select: &str,
) -> Vec<(i64, i64, String)> {
    let context = SessionContext::new();
    context
        .register_table(
            table.table_name.as_str(),
            Arc::new(runtime.table_provider(table)),
        )
        .unwrap();
    let batches = context.sql(select).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push((
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(row),
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(row),
                arrow::util::display::array_value_to_string(batch.column(2), row)
                    .unwrap(),
            ));
        }
    }
    rows.sort();
    rows
}

/// A top-k over a derived window step whose input is a join step: the window
/// step carries the payload columns the consumer reads, and its own keys come
/// from the join step's row identities.
#[test_log::test(tokio::test)]
async fn a_top_k_over_a_window_over_a_join_step_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der13_f_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_der13_d_{suffix}")).await;
    let window_column =
        |function: WindowFunction, value: Option<&str>, name: &str| WindowColumn {
            function,
            value_column: value.map(str::to_string),
            window_args: None,
            window_filter: None,
            ignore_nulls: false,
            window_frame: None,
            column: name.to_string(),
        };
    // The join step's layout: the wide payload columns and both identities.
    let join_step_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("__left_pk_k", DataType::Int64, false),
        Field::new("__right_pk_k", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let step_schema = window_columns_mv_schema_for_with_payload(
        &join_step_schema,
        &["g".to_string()],
        &["__left_pk_k".to_string(), "__right_pk_k".to_string()],
        &["k".to_string(), "v".to_string()],
        &[
            window_column(WindowFunction::Sum, Some("v"), "ws"),
            window_column(WindowFunction::RowNumber, None, "rn"),
        ],
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der13_mv_{suffix}"),
                table_path(&dir, "mv"),
                top_k_mv_schema_for(
                    &step_schema,
                    &[
                        "g".to_string(),
                        "__left_pk_k".to_string(),
                        "__right_pk_k".to_string(),
                    ],
                    &["k".to_string(), "ws".to_string()],
                )
                .unwrap(),
            )
            .with_primary_keys(vec![
                "g".to_string(),
                "__left_pk_k".to_string(),
                "__right_pk_k".to_string(),
            ]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, ws FROM (SELECT f.k AS k, sum(d.v) over \
         (partition by f.g order by d.v) AS ws, row_number() over \
         (partition by f.g order by d.v) AS rn \
         FROM {} f JOIN {} d ON d.k = f.k) t WHERE rn <= 2",
        mv.table_name, fact.table_name, dim.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 30, "insert"),
            (3, "b", 20, "insert"),
        ]),
    )
    .await
    .unwrap();
    dim.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 100, "insert"),
            (2, "a", 200, "insert"),
            (3, "b", 300, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let expected = format!(
        "select k, ws from (select f.k as k, sum(d.v) over \
         (partition by f.g order by d.v) as ws, row_number() over \
         (partition by f.g order by d.v) as rn \
         from (select * from {} where op <> 'delete') f \
         join (select * from {} where op <> 'delete') d on d.k = f.k) t \
         where rn <= 2",
        fact.table_name, dim.table_name
    );
    assert_eq!(
        read_pairs_i64(
            runtime,
            &[&mv],
            &format!("select k, ws from {} order by k", mv.table_name)
        )
        .await,
        read_pairs_i64(runtime, &[&fact, &dim], &format!("{expected} order by k")).await
    );
    // A new fact row shifts the ordering inside its partition.
    fact.append_batch(runtime.client(), source_batch(&[(4, "a", 5, "insert")]))
        .await
        .unwrap();
    dim.append_batch(runtime.client(), source_batch(&[(4, "a", 400, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_pairs_i64(
            runtime,
            &[&mv],
            &format!("select k, ws from {} order by k", mv.table_name)
        )
        .await,
        read_pairs_i64(runtime, &[&fact, &dim], &format!("{expected} order by k")).await
    );
}

/// A select-list view over a **multi-window** step (two clauses with
/// different order directions): the step carries the payload columns the
/// layout holds, and its MV schema and refresh agree on them.
#[test_log::test(tokio::test)]
async fn a_row_over_a_multi_window_step_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der15_f_{suffix}")).await;
    let window_column =
        |function: WindowFunction, value: Option<&str>, name: &str| WindowColumn {
            function,
            value_column: value.map(str::to_string),
            window_args: None,
            window_filter: None,
            ignore_nulls: false,
            window_frame: None,
            column: name.to_string(),
        };
    let step_schema = multi_window_mv_schema_for_with_payload(
        &source_schema(),
        &["k".to_string()],
        &["v".to_string()],
        &[
            WindowGroupSpec {
                partition_keys: vec!["g".to_string()],
                order_keys: vec!["v".to_string()],
                order_by: Vec::new(),
                columns: vec![window_column(WindowFunction::Sum, Some("v"), "ws")],
            },
            WindowGroupSpec {
                partition_keys: vec!["g".to_string()],
                order_keys: vec!["v".to_string()],
                order_by: vec!["v desc".to_string()],
                columns: vec![window_column(WindowFunction::RowNumber, None, "rn")],
            },
        ],
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der15_mv_{suffix}"),
                table_path(&dir, "mv"),
                row_expr_mv_schema_for(
                    &step_schema,
                    &[
                        "k".to_string(),
                        "ws".to_string(),
                        "v".to_string(),
                        "rn".to_string(),
                    ],
                    &[],
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, ws, v, rn FROM (SELECT k, g, v, sum(v) over \
         (partition by g order by v) AS ws, row_number() over \
         (partition by g order by v desc) AS rn FROM {}) t WHERE v >= 20",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 30, "insert"),
            (3, "b", 20, "insert"),
            (4, "a", 50, "insert"),
            (5, "b", 40, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let expected = format!(
        "select k, ws, v from (select k, g, v, sum(v) over \
         (partition by g order by v) as ws, row_number() over \
         (partition by g order by v desc) as rn from {} where op <> 'delete') t \
         where v >= 20",
        fact.table_name
    );
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k, ws, v from {} order by k", mv.table_name)
        )
        .await,
        read_triples_i64(runtime, &[&fact], &format!("{expected} order by k")).await
    );
    // An updated ordering value moves the row through both clauses.
    fact.append_batch(runtime.client(), source_batch(&[(2, "a", 60, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k, ws, v from {} order by k", mv.table_name)
        )
        .await,
        read_triples_i64(runtime, &[&fact], &format!("{expected} order by k")).await
    );
}

/// The `(k, ws, v)` rows of a window-consumer MV ordered by `k`.
async fn read_triples_i64(
    runtime: &IvmRuntime,
    tables: &[&IvmTable],
    select: &str,
) -> Vec<(i64, i64, i64)> {
    let context = SessionContext::new();
    for table in tables {
        context
            .register_table(
                table.table_name.as_str(),
                Arc::new(runtime.table_provider(table)),
            )
            .unwrap();
    }
    let batches = context.sql(select).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push((
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(row),
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(row),
                batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(row),
            ));
        }
    }
    rows.sort();
    rows
}

/// Two non-null key columns and two nullable right payload columns.
async fn read_quad_opt_i64(
    runtime: &IvmRuntime,
    table: &IvmTable,
    select: &str,
) -> Vec<(i64, i64, Option<i64>, Option<i64>)> {
    let context = SessionContext::new();
    context
        .register_table(
            table.table_name.as_str(),
            Arc::new(runtime.table_provider(table)),
        )
        .unwrap();
    let batches = context.sql(select).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let first = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let second = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let third = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let fourth = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                first.value(row),
                second.value(row),
                (!third.is_null(row)).then(|| third.value(row)),
                (!fourth.is_null(row)).then(|| fourth.value(row)),
            ));
        }
    }
    rows.sort();
    rows
}

/// The `(k, ws)` rows of a top-k-over-window MV ordered by `k`.
async fn read_pairs_i64(
    runtime: &IvmRuntime,
    tables: &[&IvmTable],
    select: &str,
) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    for table in tables {
        context
            .register_table(
                table.table_name.as_str(),
                Arc::new(runtime.table_provider(table)),
            )
            .unwrap();
    }
    let batches = context.sql(select).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push((
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(row),
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(row),
            ));
        }
    }
    rows.sort();
    rows
}

/// A top-k over a **COUNT(DISTINCT)** step.
#[test_log::test(tokio::test)]
async fn a_top_k_over_a_distinct_step_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der11_f_{suffix}")).await;
    let step_schema = lakesoul_ivm::distinct_agg_mv_schema_for(
        &source_schema(),
        &["g".to_string()],
        "v",
        lakesoul_ivm::DistinctAggKind::Count,
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der11_mv_{suffix}"),
                table_path(&dir, "mv"),
                lakesoul_ivm::top_k_mv_schema_for(
                    &step_schema,
                    &["g".to_string()],
                    &["g".to_string(), "value".to_string()],
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT g, value FROM (SELECT g, COUNT(DISTINCT v) AS value          FROM {} GROUP BY g) t ORDER BY value DESC LIMIT 2",
        mv.table_name, fact.table_name
    );
    fact.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a", 10, "insert"),
            (2, "a", 20, "insert"),
            (3, "b", 10, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    let info = runtime
        .metadata()
        .list_views()
        .await
        .unwrap()
        .into_iter()
        .find(|view| view.view_id == mv.table_id)
        .unwrap();
    println!("REASON {:?}", info.fallback_reason);
    assert_eq!(execution.action.label(), "bootstrap");
    assert!(derived_step_view(runtime, &mv).await.is_some());
    let expected = format!(
        "select g, value from (select g, count(distinct v) as value from {}          where op <> 'delete' group by g) t order by value desc, g limit 2",
        fact.table_name
    );
    assert_eq!(
        read_pair_rows(
            runtime,
            &mv,
            &format!("select g, value from {} order by g", mv.table_name)
        )
        .await,
        read_pair_rows(runtime, &fact, &expected).await
    );

    // A new distinct value for `b` ties it with `a`; the key breaks the tie.
    fact.append_batch(runtime.client(), source_batch(&[(4, "b", 20, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    let info = runtime
        .metadata()
        .list_views()
        .await
        .unwrap()
        .into_iter()
        .find(|view| view.view_id == mv.table_id)
        .unwrap();
    println!("REASON {:?}", info.fallback_reason);
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_pair_rows(
            runtime,
            &mv,
            &format!("select g, value from {} order by g", mv.table_name)
        )
        .await,
        read_pair_rows(runtime, &fact, &expected).await
    );
}

/// The `(k, c1, c2)` rows of a two-count aggregate over a lookup chain.
async fn read_chain_counts(
    runtime: &IvmRuntime,
    mv: &IvmTable,
) -> Vec<(Option<i64>, Option<i64>, Option<i64>)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select k, c1, c2 from mv order by k")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    triple_rows(&batches)
}

/// The full recompute of the two-count aggregate over the current source rows.
async fn full_chain_counts(
    runtime: &IvmRuntime,
    base: &IvmTable,
    first: &IvmTable,
    second: &IvmTable,
    reference: &str,
) -> Vec<(Option<i64>, Option<i64>, Option<i64>)> {
    let context = SessionContext::new();
    for (name, table) in [("base", base), ("r1", first), ("r2", second)] {
        context
            .register_table(name, Arc::new(runtime.table_provider(table)))
            .unwrap();
    }
    let batches = context
        .sql(reference)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    triple_rows(&batches)
}

/// Build one chain of two 1:1 left lookups that share the same join keys.  The
/// compiler fuses the two steps into one multi-right lookup, so a right change
/// still probes the shared left key index instead of scanning the base.
#[test_log::test(tokio::test)]
async fn two_lookups_with_the_same_keys_fuse_and_stay_correct() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();

    let base_schema = Arc::new(Schema::new(vec![
        // The base key is nullable on purpose: a fused multi-lookup must
        // keep the source nullability instead of forcing every payload that
        // is also a base key to non-nullable.
        Field::new("id", DataType::Int64, true),
        Field::new("k", DataType::Int64, false),
        Field::new("av", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let base = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ml_base_{suffix}"),
                table_path(&dir, "base"),
                base_schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let first = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ml_first_{suffix}"),
                table_path(&dir, "first"),
                right_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let second = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ml_second_{suffix}"),
                table_path(&dir, "second"),
                right_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();

    let derived_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v1", DataType::Int64, true),
        Field::new("v2", DataType::Int64, true),
    ]));
    let mv_schema = multi_agg_mv_schema_for(
        &derived_schema,
        &["k".to_string()],
        &[],
        &[
            ("c1".to_string(), DataType::Int64),
            ("c2".to_string(), DataType::Int64),
        ],
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_ml_mv_{suffix}"),
                table_path(&dir, "mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, COUNT(v1) AS c1, COUNT(v2) AS c2 FROM (\
         SELECT x.k, x.v1, r2.v AS v2 FROM (\
           SELECT b.id, b.k, r1.v AS v1 FROM {} b \
           LEFT JOIN {} r1 ON b.k = r1.k) x \
         LEFT JOIN {} r2 ON x.k = r2.k) t GROUP BY k",
        mv.table_name, base.table_name, first.table_name, second.table_name
    );
    let reference = format!(
        "select b.k as k, count(r1.v) as c1, count(r2.v) as c2 \
         from (select * from base where \"{CHANGE_COLUMN}\" <> 'delete') b \
         left join (select * from r1 where \"{CHANGE_COLUMN}\" <> 'delete') r1 \
         on b.k = r1.k \
         left join (select * from r2 where \"{CHANGE_COLUMN}\" <> 'delete') r2 \
         on b.k = r2.k \
         group by b.k order by b.k"
    );
    base.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            base_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values([1, 2, 3])),
                Arc::new(Int64Array::from_iter_values([10, 20, 30])),
                Arc::new(Int64Array::from_iter_values([100, 200, 300])),
                Arc::new(StringArray::from_iter_values([
                    "insert", "insert", "insert",
                ])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    first
        .append_batch(
            runtime.client(),
            RecordBatch::try_new(
                right_schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values([10, 20])),
                    Arc::new(Int64Array::from_iter_values([1, 2])),
                    Arc::new(StringArray::from_iter_values(["insert", "insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    second
        .append_batch(
            runtime.client(),
            RecordBatch::try_new(
                right_schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values([10, 30])),
                    Arc::new(Int64Array::from_iter_values([10, 30])),
                    Arc::new(StringArray::from_iter_values(["insert", "insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_chain_counts(runtime, &mv).await,
        full_chain_counts(runtime, &base, &first, &second, &reference).await
    );

    // The target reads a fused multi-right lookup: the left source is the
    // base, and both rights are unique by the shared key.
    let mut fused = None;
    for view in runtime.metadata().list_views().await.unwrap() {
        let Some(spec) = runtime
            .metadata()
            .get_view_spec(&view.view_id)
            .await
            .unwrap()
        else {
            continue;
        };
        if spec["kind"] == "multi_lookup_join" && spec["left_table_id"] == base.table_id {
            fused = Some(view.view_id);
            break;
        }
    }
    let fused = fused.expect("a fused multi lookup view");
    let spec = runtime
        .metadata()
        .get_view_spec(&fused)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(spec["kind"], "multi_lookup_join");
    assert_eq!(spec["left_table_id"], base.table_id);
    let right_ids = spec["rights"]
        .as_array()
        .unwrap()
        .iter()
        .map(|right| right["table_id"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(
        right_ids,
        vec![first.table_id.clone(), second.table_id.clone()]
    );

    // A change in only the second right probes the shared left index.
    second
        .append_batch(
            runtime.client(),
            RecordBatch::try_new(
                right_schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values([10])),
                    Arc::new(Int64Array::from_iter_values([11])),
                    Arc::new(StringArray::from_iter_values(["insert"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_counts(runtime, &mv).await,
        full_chain_counts(runtime, &base, &first, &second, &reference).await
    );

    // A base join-key change moves a base row between groups.
    base.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            base_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values([3])),
                Arc::new(Int64Array::from_iter_values([10])),
                Arc::new(Int64Array::from_iter_values([300])),
                Arc::new(StringArray::from_iter_values(["insert"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_counts(runtime, &mv).await,
        full_chain_counts(runtime, &base, &first, &second, &reference).await
    );

    // A right delete and a base delete in one window.
    first
        .append_batch(
            runtime.client(),
            RecordBatch::try_new(
                right_schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values([20])),
                    Arc::new(Int64Array::from_iter_values([2])),
                    Arc::new(StringArray::from_iter_values(["delete"])),
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    base.append_batch(
        runtime.client(),
        RecordBatch::try_new(
            base_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values([1])),
                Arc::new(Int64Array::from_iter_values([10])),
                Arc::new(Int64Array::from_iter_values([100])),
                Arc::new(StringArray::from_iter_values(["delete"])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_chain_counts(runtime, &mv).await,
        full_chain_counts(runtime, &base, &first, &second, &reference).await
    );

    for table in [&base, &first, &second, &mv] {
        runtime
            .client()
            .drop_table(&table.table_name, "default")
            .await
            .unwrap();
    }
    drop(dir);
}

/// The sink target schema: the user columns plus the two internal columns.
fn sink_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("revenue", DataType::Int64, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]))
}

async fn sink_batches(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<RecordBatch> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    context
        .sql("select g, revenue, cnt from mv order by g")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap()
}

fn decode_group_int_rows(batches: &[RecordBatch]) -> Vec<(String, i64, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let revenue = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                groups.value(row).to_string(),
                revenue.value(row),
                counts.value(row),
            ));
        }
    }
    rows
}

fn decode_group_decimal_rows(batches: &[RecordBatch]) -> Vec<(String, String, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let revenue = batch
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                groups.value(row).to_string(),
                revenue.value_as_string(row),
                counts.value(row),
            ));
        }
    }
    rows
}

async fn read_sink_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(String, i64, i64)> {
    decode_group_int_rows(&sink_batches(runtime, mv).await)
}

async fn three_way_batches(
    runtime: &IvmRuntime,
    a: &IvmTable,
    b: &IvmTable,
    c: &IvmTable,
    sql: &str,
) -> Vec<RecordBatch> {
    let context = SessionContext::new();
    for (name, table) in [("a", a), ("b", b), ("c", c)] {
        context
            .register_table(name, Arc::new(runtime.table_provider(table)))
            .unwrap();
    }
    context.sql(sql).await.unwrap().collect().await.unwrap()
}

async fn full_three_way(
    runtime: &IvmRuntime,
    a: &IvmTable,
    b: &IvmTable,
    c: &IvmTable,
) -> Vec<(String, i64, i64)> {
    let batches = three_way_batches(
        runtime,
        a,
        b,
        c,
        "select a.g as g, sum(c.w) as revenue, count(*) as cnt \
         from a join b on a.k = b.k join c on b.v = c.k \
         where a.op <> 'delete' and b.op <> 'delete' and c.op <> 'delete' \
         group by a.g order by g",
    )
    .await;
    decode_group_int_rows(&batches)
}

/// The full recompute when the group key is the last join side's key (the
/// TPC-H shape: group by `lineitem.l_orderkey`, join `orders.o_orderkey`).
async fn full_three_way_last_key(
    runtime: &IvmRuntime,
    a: &IvmTable,
    b: &IvmTable,
    c: &IvmTable,
) -> Vec<(String, i64, i64)> {
    let batches = three_way_batches(
        runtime,
        a,
        b,
        c,
        "select c.g as g, sum(c.w) as revenue, count(*) as cnt \
         from a join b on a.k = b.g join c on b.k = c.g \
         where a.op <> 'delete' and b.op <> 'delete' and c.op <> 'delete' \
           and a.g = 'BUILDING' and b.v < 100 and c.w > 0 \
         group by c.g order by g",
    )
    .await;
    decode_group_int_rows(&batches)
}

async fn full_three_way_last_key_date(
    runtime: &IvmRuntime,
    a: &IvmTable,
    b: &IvmTable,
    c: &IvmTable,
) -> Vec<(String, i64, i64)> {
    let batches = three_way_batches(
        runtime,
        a,
        b,
        c,
        "select c.g as g, sum(c.w) as revenue, count(*) as cnt \
         from a join b on a.k = b.g join c on b.k = c.g \
         where a.op <> 'delete' and b.op <> 'delete' and c.op <> 'delete' \
           and a.g = 'BUILDING' and b.v < 100 \
           and c.d > CAST('1995-03-15' AS date) \
         group by c.g order by g",
    )
    .await;
    decode_group_int_rows(&batches)
}

fn source_schema_w_decimal() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("w", DataType::Decimal128(15, 2), false),
        Field::new("d", DataType::Date32, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn source_batch_w_decimal(rows: &[(i64, &str, i128, i32, &str)]) -> RecordBatch {
    let values = Decimal128Array::from_iter_values(rows.iter().map(|row| row.2))
        .with_precision_and_scale(15, 2)
        .unwrap();
    RecordBatch::try_new(
        source_schema_w_decimal(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(values),
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|row| row.3))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.4))),
        ],
    )
    .unwrap()
}

async fn create_source_w_composite_no_cdc_parquet_decimal(
    runtime: &IvmRuntime,
    dir: &tempfile::TempDir,
    name: &str,
) -> IvmTable {
    let mut options =
        IvmTableOptions::new(name, table_path(dir, name), source_schema_w_decimal())
            .with_primary_keys(vec!["g".to_string(), "k".to_string()])
            .with_file_format(PhysicalFormat::Parquet);
    options.hash_bucket_num = "2".to_string();
    runtime.create_table(options).await.unwrap()
}

fn sink_schema_decimal() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("revenue", DataType::Decimal128(28, 2), true),
        Field::new("cnt", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]))
}

async fn read_sink_mv_decimal(
    runtime: &IvmRuntime,
    mv: &IvmTable,
) -> Vec<(String, String, i64)> {
    decode_group_decimal_rows(&sink_batches(runtime, mv).await)
}

async fn full_three_way_decimal(
    runtime: &IvmRuntime,
    a: &IvmTable,
    b: &IvmTable,
    c: &IvmTable,
) -> Vec<(String, String, i64)> {
    let batches = three_way_batches(
        runtime,
        a,
        b,
        c,
        "select c.g as g, \
                sum(cast(c.w * (1 - 0.06) as decimal(18,2))) as revenue, \
                count(*) as cnt \
         from a join b on a.k = b.g join c on b.k = c.g \
         where a.op <> 'delete' and b.op <> 'delete' and c.op <> 'delete' \
           and a.g = 'BUILDING' and b.v < 100 \
           and c.d > CAST('1995-03-15' AS date) \
         group by c.g order by g",
    )
    .await;
    decode_group_decimal_rows(&batches)
}

/// A three-way join aggregate whose target is a projection sink: the state
/// schema (`g, sum_v, count_v, ...`) differs from the user columns
/// (`g, revenue, cnt, ...`).  The sink must still see every changed group.
#[test_log::test(tokio::test)]
async fn three_way_join_aggregate_through_a_sink_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_der3_a_{suffix}")).await;
    let b = create_source(&runtime, &dir, &format!("ivm_der3_b_{suffix}")).await;
    let c = create_source_w(&runtime, &dir, &format!("ivm_der3_c_{suffix}")).await;
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der3_mv_{suffix}"),
                table_path(&dir, "mv"),
                sink_schema(),
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.g, SUM(c.w) AS revenue, COUNT(*) AS cnt \
         FROM {} a JOIN {} b ON a.k = b.k JOIN {} c ON b.v = c.k GROUP BY a.g",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );

    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "a", 10, "insert"), (2, "b", 20, "insert")]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        source_batch(&[(1, "x", 1, "insert"), (2, "y", 2, "insert")]),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        source_batch_w(&[(1, "p", 100, "insert"), (2, "q", 200, "insert")]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sink_mv(runtime, &mv).await,
        full_three_way(runtime, &a, &b, &c).await
    );

    // A new row on the last join side must reach the sink's group.
    c.append_batch(runtime.client(), source_batch_w(&[(1, "r", 50, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sink_mv(runtime, &mv).await,
        full_three_way(runtime, &a, &b, &c).await
    );

    for table in [&a, &b, &c, &mv] {
        runtime
            .client()
            .drop_table(&table.table_name, "default")
            .await
            .unwrap();
    }
    drop(dir);
}

/// The same three-way join aggregate over sources without an explicit CDC
/// column: the TPC-H fixture tables use the internal `rowKinds` column, and a
/// direct SQL `INSERT` (IVM off) writes only that column.
#[test_log::test(tokio::test)]
async fn three_way_join_aggregate_without_cdc_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source_no_cdc(&runtime, &dir, &format!("ivm_der3n_a_{suffix}")).await;
    let b = create_source_no_cdc(&runtime, &dir, &format!("ivm_der3n_b_{suffix}")).await;
    let c = create_source_w_composite_no_cdc(
        &runtime,
        &dir,
        &format!("ivm_der3n_c_{suffix}"),
    )
    .await;
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der3n_mv_{suffix}"),
                table_path(&dir, "mv"),
                sink_schema(),
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT c.g, SUM(c.w) AS revenue, COUNT(*) AS cnt \
         FROM {} a JOIN {} b ON a.k = b.g JOIN {} c ON b.k = c.g \
         WHERE a.g = 'BUILDING' AND b.v < 100 AND c.w > 0 GROUP BY c.g",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );

    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "BUILDING", 0, "insert"), (2, "OTHER", 0, "insert")]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        source_batch(&[(10, "1", 0, "insert"), (20, "2", 0, "insert")]),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        source_batch_w(&[
            (100, "10", 50, "insert"),
            (101, "10", 100, "insert"),
            (200, "20", 200, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sink_mv(runtime, &mv).await,
        full_three_way_last_key(runtime, &a, &b, &c).await
    );

    let delta = (0..1_000)
        .map(|index| (1_000 + index as i64, "10", 1, "insert"))
        .collect::<Vec<_>>();
    c.append_batch(runtime.client(), source_batch_w(&delta))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sink_mv(runtime, &mv).await,
        full_three_way_last_key(runtime, &a, &b, &c).await
    );

    for table in [&a, &b, &c, &mv] {
        runtime
            .client()
            .drop_table(&table.table_name, "default")
            .await
            .unwrap();
    }
    drop(dir);
}

/// The same shape at a larger cardinality: 10k groups and 100k source rows,
/// then one new row per group.  This is the scale at which the TPC-H Q3
/// benchmark starts losing groups.
#[test_log::test(tokio::test)]
#[ignore = "large synthetic reproduction; run manually"]
async fn three_way_join_aggregate_many_groups_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a =
        create_source_no_cdc_parquet(&runtime, &dir, &format!("ivm_der3m_a_{suffix}"))
            .await;
    let b =
        create_source_no_cdc_parquet(&runtime, &dir, &format!("ivm_der3m_b_{suffix}"))
            .await;
    let c = create_source_w_composite_no_cdc(
        &runtime,
        &dir,
        &format!("ivm_der3m_c_{suffix}"),
    )
    .await;
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der3m_mv_{suffix}"),
                table_path(&dir, "mv"),
                sink_schema(),
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT c.g, SUM(c.w) AS revenue, COUNT(*) AS cnt \
         FROM {} a JOIN {} b ON a.k = b.g JOIN {} c ON b.k = c.g \
         WHERE a.g = 'BUILDING' AND b.v < 100 AND c.w > 0 GROUP BY c.g",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );

    const GROUPS: i64 = 60_000;
    const LINES: i64 = 10;
    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "BUILDING", 0, "insert")]),
    )
    .await
    .unwrap();
    let mut orders = (0..GROUPS)
        .map(|group| (group, "1", 0, "insert"))
        .collect::<Vec<_>>();
    // A group whose only lineitems are before the date boundary: the full
    // query excludes it, and the incremental path must exclude it too.
    orders.push((999_999, "1", 0, "insert"));
    b.append_batch(runtime.client(), source_batch(&orders))
        .await
        .unwrap();
    let mut lineitems = Vec::with_capacity((GROUPS * LINES) as usize);
    for group in 0..GROUPS {
        for line in 0..LINES {
            lineitems.push((
                group * LINES + line,
                Box::leak(group.to_string().into_boxed_str()) as &str,
                1,
                "insert",
            ));
        }
    }
    c.append_batch(runtime.client(), source_batch_w(&lineitems))
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sink_mv(runtime, &mv).await,
        full_three_way_last_key(runtime, &a, &b, &c).await
    );

    let delta = (0..GROUPS)
        .map(|group| {
            (
                1_000_000 + group,
                Box::leak(group.to_string().into_boxed_str()) as &str,
                1,
                "insert",
            )
        })
        .collect::<Vec<_>>();
    c.append_batch(runtime.client(), source_batch_w(&delta))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sink_mv(runtime, &mv).await,
        full_three_way_last_key(runtime, &a, &b, &c).await
    );

    for table in [&a, &b, &c, &mv] {
        runtime
            .client()
            .drop_table(&table.table_name, "default")
            .await
            .unwrap();
    }
    drop(dir);
}

/// The Q3 date-filter shape: the lineitem-side filter is on a `Date32`
/// column, and the delta rows are new lineitems for existing orders.
#[test_log::test(tokio::test)]
async fn three_way_join_aggregate_date_filter_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a =
        create_source_no_cdc_parquet(&runtime, &dir, &format!("ivm_der3d_a_{suffix}"))
            .await;
    let b =
        create_source_no_cdc_parquet(&runtime, &dir, &format!("ivm_der3d_b_{suffix}"))
            .await;
    let c = create_source_w_composite_no_cdc_parquet_date(
        &runtime,
        &dir,
        &format!("ivm_der3d_c_{suffix}"),
    )
    .await;
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der3d_mv_{suffix}"),
                table_path(&dir, "mv"),
                sink_schema(),
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT c.g, SUM(c.w) AS revenue, COUNT(*) AS cnt \
         FROM {} a JOIN {} b ON a.k = b.g JOIN {} c ON b.k = c.g \
         WHERE a.g = 'BUILDING' AND b.v < 100 AND c.d > CAST('1995-03-15' AS date) \
         GROUP BY c.g",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );

    const GROUPS: i64 = 10_000;
    const LINES: i64 = 10;
    const SHIP_DATE: i32 = 9_282;
    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "BUILDING", 0, "insert")]),
    )
    .await
    .unwrap();
    let orders = (0..GROUPS)
        .map(|group| (group, "1", 0, "insert"))
        .collect::<Vec<_>>();
    b.append_batch(runtime.client(), source_batch(&orders))
        .await
        .unwrap();
    let mut lineitems = Vec::with_capacity((GROUPS * LINES) as usize);
    for group in 0..GROUPS {
        for line in 0..LINES {
            lineitems.push((
                group * LINES + line,
                Box::leak(group.to_string().into_boxed_str()) as &str,
                1,
                if line < LINES / 2 { SHIP_DATE } else { 9_000 },
                "insert",
            ));
        }
    }
    for line in 0..LINES {
        lineitems.push((2_000_000 + line, "999999", 1, 9_000, "insert"));
    }
    c.append_batch(runtime.client(), source_batch_w_date(&lineitems))
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sink_mv(runtime, &mv).await,
        full_three_way_last_key_date(runtime, &a, &b, &c).await
    );

    let mut delta = (0..GROUPS)
        .map(|group| {
            (
                1_000_000 + group,
                Box::leak(group.to_string().into_boxed_str()) as &str,
                1,
                SHIP_DATE,
                "insert",
            )
        })
        .collect::<Vec<_>>();
    // The previously excluded group now gets one passing lineitem.
    delta.push((3_000_000, "999999", 1, SHIP_DATE, "insert"));
    c.append_batch(runtime.client(), source_batch_w_date(&delta))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sink_mv(runtime, &mv).await,
        full_three_way_last_key_date(runtime, &a, &b, &c).await
    );

    for table in [&a, &b, &c, &mv] {
        runtime
            .client()
            .drop_table(&table.table_name, "default")
            .await
            .unwrap();
    }
    drop(dir);
}

/// The Q3 aggregate shape: a decimal payload through the derived join and a
/// decimal `SUM` in the sink target.
#[test_log::test(tokio::test)]
async fn three_way_join_decimal_aggregate_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a =
        create_source_no_cdc_parquet(&runtime, &dir, &format!("ivm_der3c_a_{suffix}"))
            .await;
    let b =
        create_source_no_cdc_parquet(&runtime, &dir, &format!("ivm_der3c_b_{suffix}"))
            .await;
    let c = create_source_w_composite_no_cdc_parquet_decimal(
        &runtime,
        &dir,
        &format!("ivm_der3c_c_{suffix}"),
    )
    .await;
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der3c_mv_{suffix}"),
                table_path(&dir, "mv"),
                sink_schema_decimal(),
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} \
         SELECT c.g, SUM(CAST(c.w * (1 - 0.06) AS DECIMAL(18,2))) AS revenue, \
                COUNT(*) AS cnt \
         FROM {} a JOIN {} b ON a.k = b.g JOIN {} c ON b.k = c.g \
         WHERE a.g = 'BUILDING' AND b.v < 100 AND c.d > CAST('1995-03-15' AS date) \
         GROUP BY c.g",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );

    const GROUPS: i64 = 10_000;
    const LINES: i64 = 10;
    const SHIP_DATE: i32 = 9_282;
    const VALUE: i128 = 10_000;
    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "BUILDING", 0, "insert")]),
    )
    .await
    .unwrap();
    let orders = (0..GROUPS)
        .map(|group| (group, "1", 0, "insert"))
        .collect::<Vec<_>>();
    b.append_batch(runtime.client(), source_batch(&orders))
        .await
        .unwrap();
    let mut lineitems = Vec::with_capacity((GROUPS * LINES) as usize);
    for group in 0..GROUPS {
        for line in 0..LINES {
            lineitems.push((
                group * LINES + line,
                Box::leak(group.to_string().into_boxed_str()) as &str,
                VALUE,
                SHIP_DATE,
                "insert",
            ));
        }
    }
    c.append_batch(runtime.client(), source_batch_w_decimal(&lineitems))
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sink_mv_decimal(runtime, &mv).await,
        full_three_way_decimal(runtime, &a, &b, &c).await
    );

    let delta = (0..GROUPS)
        .map(|group| {
            (
                1_000_000 + group,
                Box::leak(group.to_string().into_boxed_str()) as &str,
                VALUE,
                SHIP_DATE,
                "insert",
            )
        })
        .collect::<Vec<_>>();
    c.append_batch(runtime.client(), source_batch_w_decimal(&delta))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sink_mv_decimal(runtime, &mv).await,
        full_three_way_decimal(runtime, &a, &b, &c).await
    );

    for table in [&a, &b, &c, &mv] {
        runtime
            .client()
            .drop_table(&table.table_name, "default")
            .await
            .unwrap();
    }
    drop(dir);
}

/// A dimension whose key column has a different name from the fact's key
/// (`f.k = d.dk`): the derived pair join materializes the key pair once
/// under the left name, and an outer aggregate that groups by the right
/// name (or simply carries it in the subplan schema) must still resolve.
fn dim_schema_dk() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("dk", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn dim_batch_dk(rows: &[(i64, &str, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        dim_schema_dk(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap()
}

async fn read_key_sum_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select k, sum_v from mv order by k")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((keys.value(row), sums.value(row)));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn aggregate_over_join_with_differently_named_keys_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = create_source(&runtime, &dir, &format!("ivm_der_dk_f_{suffix}")).await;
    let dim = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_der_dk_d_{suffix}"),
                table_path(&dir, "dk_dim"),
                dim_schema_dk(),
            )
            .with_primary_keys(vec!["dk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();

    let join = lakesoul_ivm::wide_keyed_join_view_schema_for(
        &source_schema(),
        &dim_schema_dk(),
        &["k".to_string()],
        &["dk".to_string()],
        &["k".to_string()],
        &[lakesoul_ivm::JoinOutputColumn {
            side: lakesoul_ivm::JoinSide::Right,
            column: "v".to_string(),
            name: "v".to_string(),
        }],
    )
    .unwrap();
    let mv_schema =
        sum_count_mv_schema_for(&join, &["k".to_string()], Some("v")).unwrap();
    let mut mv_options = IvmTableOptions::new(
        format!("ivm_der_dk_mv_{suffix}"),
        table_path(&dir, "dk_mv"),
        mv_schema,
    )
    .with_primary_keys(vec!["k".to_string()]);
    mv_options.hash_bucket_num = "8".to_string();
    let mv = runtime.create_table(mv_options).await.unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT d.dk AS k, SUM(d.v) AS sum_v FROM {} f          JOIN {} d ON f.k = d.dk GROUP BY d.dk",
        mv.table_name, fact.table_name, dim.table_name
    );

    fact.append_batch(
        runtime.client(),
        source_batch(&[(1, "a", 10, "insert"), (2, "a", 20, "insert")]),
    )
    .await
    .unwrap();
    dim.append_batch(
        runtime.client(),
        dim_batch_dk(&[(1, "x", 7, "insert"), (2, "y", 8, "insert")]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_key_sum_mv(runtime, &mv).await, vec![(1, 7), (2, 8)]);

    // The dimension value updates through the derived step.
    dim.append_batch(runtime.client(), dim_batch_dk(&[(1, "x", 70, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_key_sum_mv(runtime, &mv).await, vec![(1, 70), (2, 8)]);
}

async fn read_year_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(String, i32, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select gname, yr, sum_v from mv order by gname, yr")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let years = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        let sums = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                names.value(row).to_string(),
                years.value(row),
                sums.value(row),
            ));
        }
    }
    rows
}

/// The Q9 shape: a computed group key (`extract(year ...)`) over a derived
/// join projection.  The optimizer substitutes the projection's expression
/// into the grouping key, so the outer aggregate must recover the alias
/// from its own output field, and the key must be provably non-nullable
/// over the NOT NULL date column.
#[test_log::test(tokio::test)]
async fn aggregate_over_join_with_extracted_year_key_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_deryr_f_{suffix}"),
                table_path(&dir, "yr_fact"),
                source_schema_w_date(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let dim = create_source(&runtime, &dir, &format!("ivm_deryr_d_{suffix}")).await;
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("gname", DataType::Utf8, false),
        Field::new("yr", DataType::Int32, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_deryr_mv_{suffix}"),
                table_path(&dir, "yr_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["gname".to_string(), "yr".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT gname, yr, SUM(amt) AS sum_v FROM (           SELECT d.g AS gname, extract(year FROM f.d) AS yr, f.w AS amt            FROM {} f JOIN {} d ON f.k = d.k) sub GROUP BY gname, yr",
        mv.table_name, fact.table_name, dim.table_name
    );

    fact.append_batch(
        runtime.client(),
        source_batch_w_date(&[
            (1, "a", 10, 9282, "insert"),
            (2, "a", 20, 9556, "insert"),
            (3, "b", 5, 9145, "insert"),
        ]),
    )
    .await
    .unwrap();
    dim.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 7, "insert"),
            (2, "y", 8, "insert"),
            (3, "x", 9, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_year_mv(runtime, &mv).await,
        vec![("x".to_string(), 1995, 15), ("y".to_string(), 1996, 20)]
    );

    fact.append_batch(
        runtime.client(),
        source_batch_w_date(&[(4, "a", 1, 9282, "insert")]),
    )
    .await
    .unwrap();
    dim.append_batch(runtime.client(), source_batch(&[(4, "x", 0, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_year_mv(runtime, &mv).await,
        vec![("x".to_string(), 1995, 16), ("y".to_string(), 1996, 20)]
    );
}

async fn read_pair_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(String, String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select ga, gc, sum_v from mv order by ga, gc")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ga = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let gc = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ga.value(row).to_string(),
                gc.value(row).to_string(),
                sums.value(row),
            ));
        }
    }
    rows
}

/// The Q7 shape: a computed inner projection over a multi-way join whose
/// sources carry the same column names (`g` on both ends).  The derived
/// multi-join materializes the collisions under qualified names and the
/// outer aggregate renames each reference to its own source's column.
#[test_log::test(tokio::test)]
async fn aggregate_over_join_with_colliding_column_names_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_dercol_a_{suffix}")).await;
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_dercol_b_{suffix}"),
                table_path(&dir, "col_b"),
                source_schema_w(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let c = create_source(&runtime, &dir, &format!("ivm_dercol_c_{suffix}")).await;
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("ga", DataType::Utf8, false),
        Field::new("gc", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_dercol_mv_{suffix}"),
                table_path(&dir, "col_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["ga".to_string(), "gc".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT ga, gc, SUM(amt) AS sum_v FROM (           SELECT a.g AS ga, c.g AS gc, b.w + 1 AS amt            FROM {} a JOIN {} b ON a.k = b.k JOIN {} c ON b.k = c.k         ) sub GROUP BY ga, gc",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );

    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "a1", 100, "insert"), (2, "a2", 200, "insert")]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        source_batch_w(&[(1, "b1", 10, "insert"), (2, "b2", 20, "insert")]),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        source_batch(&[(1, "c1", 7, "insert"), (2, "c2", 8, "insert")]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_pair_mv(runtime, &mv).await,
        vec![
            ("a1".to_string(), "c1".to_string(), 11),
            ("a2".to_string(), "c2".to_string(), 21),
        ]
    );

    a.append_batch(runtime.client(), source_batch(&[(3, "a3", 0, "insert")]))
        .await
        .unwrap();
    b.append_batch(runtime.client(), source_batch_w(&[(3, "b3", 30, "insert")]))
        .await
        .unwrap();
    c.append_batch(runtime.client(), source_batch(&[(3, "c3", 0, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_pair_mv(runtime, &mv).await,
        vec![
            ("a1".to_string(), "c1".to_string(), 11),
            ("a2".to_string(), "c2".to_string(), 21),
            ("a3".to_string(), "c3".to_string(), 31),
        ]
    );
}

fn q16_part_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("brand", DataType::Utf8, false),
        Field::new("typ", DataType::Utf8, false),
        Field::new("size", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q16_part_batch(rows: &[(i64, &str, &str, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q16_part_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.3))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.4))),
        ],
    )
    .unwrap()
}

fn q16_supply_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("supp", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q16_supply_batch(rows: &[(i64, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q16_supply_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
        ],
    )
    .unwrap()
}

fn q16_supplier_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("sk", DataType::Int64, false),
        Field::new("info", DataType::Utf8, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q16_supplier_batch(rows: &[(i64, &str, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q16_supplier_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
        ],
    )
    .unwrap()
}

async fn read_q16_mv(
    runtime: &IvmRuntime,
    mv: &IvmTable,
) -> Vec<(String, String, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select brand, typ, size, supplier_cnt from mv order by brand, typ, size")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let brands = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let typs = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sizes = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                brands.value(row).to_string(),
                typs.value(row).to_string(),
                sizes.value(row),
                counts.value(row),
            ));
        }
    }
    rows
}

/// The Q16 shape: `NOT IN` over a filtered supplier, joined under a
/// `COUNT(DISTINCT)` group-by.  The anti-join over the compound left side
/// materializes as its own derived step (the join first, then the
/// semi/anti step), and supplier-side changes re-evaluate membership.
#[test_log::test(tokio::test)]
async fn aggregate_over_anti_join_with_count_distinct_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let part = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q16_part_{suffix}"),
                table_path(&dir, "q16_part"),
                q16_part_schema(),
            )
            .with_primary_keys(vec!["pk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let supply = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q16_supply_{suffix}"),
                table_path(&dir, "q16_supply"),
                q16_supply_schema(),
            )
            .with_primary_keys(vec!["pk".to_string(), "supp".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let supplier = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q16_supplier_{suffix}"),
                table_path(&dir, "q16_supplier"),
                q16_supplier_schema(),
            )
            .with_primary_keys(vec!["sk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("brand", DataType::Utf8, false),
        Field::new("typ", DataType::Utf8, false),
        Field::new("size", DataType::Int64, false),
        Field::new("supplier_cnt", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q16_mv_{suffix}"),
                table_path(&dir, "q16_mv"),
                mv_schema,
            )
            .with_primary_keys(vec![
                "brand".to_string(),
                "typ".to_string(),
                "size".to_string(),
            ])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT p.brand, p.typ, p.size, \
         COUNT(DISTINCT ps.supp) AS supplier_cnt \
         FROM {} p JOIN {} ps ON p.pk = ps.pk \
         WHERE ps.supp NOT IN (SELECT sk FROM {} WHERE info LIKE '%Complaints%') \
         GROUP BY p.brand, p.typ, p.size",
        mv.table_name, part.table_name, supply.table_name, supplier.table_name
    );

    part.append_batch(
        runtime.client(),
        q16_part_batch(&[
            (1, "Brand#1", "TYPE A", 49, "insert"),
            (2, "Brand#1", "TYPE A", 49, "insert"),
        ]),
    )
    .await
    .unwrap();
    supply
        .append_batch(
            runtime.client(),
            q16_supply_batch(&[
                (1, 1, "insert"),
                (1, 2, "insert"),
                (1, 3, "insert"),
                (2, 2, "insert"),
                (2, 4, "insert"),
            ]),
        )
        .await
        .unwrap();
    supplier
        .append_batch(
            runtime.client(),
            q16_supplier_batch(&[(2, "Customer Complaints rose", "insert")]),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_q16_mv(runtime, &mv).await,
        vec![("Brand#1".to_string(), "TYPE A".to_string(), 49, 3)]
    );

    // A supplier becoming complainy removes it from every group; a
    // partsupp delete then drops the other supplier.
    supplier
        .append_batch(
            runtime.client(),
            q16_supplier_batch(&[(3, "more Customer Complaints", "insert")]),
        )
        .await
        .unwrap();
    supply
        .append_batch(runtime.client(), q16_supply_batch(&[(2, 4, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_q16_mv(runtime, &mv).await,
        vec![("Brand#1".to_string(), "TYPE A".to_string(), 49, 1)]
    );
}

/// A residual cross-source predicate over a multi-way join (the Q7 nation
/// pairing): an `OR` of conjunctions over two sources is neither a side
/// filter nor a column comparison, so it materializes as a pair filter
/// over the joined frame.
#[test_log::test(tokio::test)]
async fn aggregate_over_join_with_cross_source_or_filter_is_materialized() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_deror_a_{suffix}")).await;
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_deror_b_{suffix}"),
                table_path(&dir, "or_b"),
                source_schema_w(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let c = create_source(&runtime, &dir, &format!("ivm_deror_c_{suffix}")).await;
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("ga", DataType::Utf8, false),
        Field::new("gc", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_deror_mv_{suffix}"),
                table_path(&dir, "or_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["ga".to_string(), "gc".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT ga, gc, SUM(amt) AS sum_v FROM (\
           SELECT a.g AS ga, c.g AS gc, b.w + 1 AS amt \
           FROM {} a JOIN {} b ON a.k = b.k JOIN {} c ON b.k = c.k \
           WHERE (a.g = 'a1' AND c.g = 'c2') OR (a.g = 'a2' AND c.g = 'c1')\
         ) sub GROUP BY ga, gc",
        mv.table_name, a.table_name, b.table_name, c.table_name
    );

    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "a1", 0, "insert"),
            (2, "a2", 0, "insert"),
            (3, "a1", 0, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        source_batch_w(&[
            (1, "b1", 10, "insert"),
            (2, "b2", 20, "insert"),
            (3, "b3", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    c.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "c1", 0, "insert"),
            (2, "c2", 0, "insert"),
            (3, "c2", 0, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_pair_mv(runtime, &mv).await,
        vec![("a1".to_string(), "c2".to_string(), 31)]
    );

    a.append_batch(runtime.client(), source_batch(&[(4, "a2", 0, "insert")]))
        .await
        .unwrap();
    b.append_batch(runtime.client(), source_batch_w(&[(4, "b4", 40, "insert")]))
        .await
        .unwrap();
    c.append_batch(runtime.client(), source_batch(&[(4, "c1", 0, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_pair_mv(runtime, &mv).await,
        vec![
            ("a1".to_string(), "c2".to_string(), 31),
            ("a2".to_string(), "c1".to_string(), 41),
        ]
    );
}

#[test_log::test(tokio::test)]
async fn semi_join_aliased_right_key_keeps_left_payload() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("k", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,b.k AS v FROM {} a JOIN {} b ON a.v=b.k",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 10, "insert"),
            (2, "y", 20, "insert"),
            (3, "q", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_key_sum_mv(runtime, &mv).await,
        vec![(1, 10), (2, 20), (3, 30)]
    );
}

#[test_log::test(tokio::test)]
async fn inner_to_semi_keeps_independent_alias() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["w".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,b.w AS price FROM {} a JOIN {} b ON a.v=b.w",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 10, "insert"),
            (2, "y", 20, "insert"),
            (3, "q", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_key_sum_mv(runtime, &mv).await,
        vec![(1, 10), (2, 20), (3, 30)]
    );
}

#[test_log::test(tokio::test)]
async fn inner_join_swapped_composite_keys_map_by_position() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["v".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.g, SUM(b.v + b.w) AS sum_v FROM {} a JOIN {} b ON a.k=b.v AND a.v=b.k GROUP BY a.g",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 10, "insert"),
            (2, "y", 20, "insert"),
            (3, "q", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 11), ("z".to_string(), 55)]
    );
}

#[test_log::test(tokio::test)]
async fn full_join_materializes_both_original_keys() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["w".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS k, SUM(COALESCE(a.v,0)+COALESCE(b.v,0)) AS sum_v FROM {} a FULL JOIN {} b ON a.v=b.v",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 10, "insert"),
            (2, "y", 20, "insert"),
            (3, "q", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_key_sum_mv(runtime, &mv).await, vec![(1, 66)]);
}

#[test_log::test(tokio::test)]
async fn left_join_duplicate_output_names_keep_physical_columns() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["w".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("preserved", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.v FROM {} a LEFT JOIN {} b ON a.v=b.v",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 10, "insert"),
            (2, "y", 20, "insert"),
            (3, "q", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_pairs_i64(
            runtime,
            &[&mv],
            &format!(
                "select k, coalesce(sum_v,0) from {} order by k",
                mv.table_name
            )
        )
        .await,
        vec![(1, 0), (2, 0), (3, 0)]
    );
}

#[test_log::test(tokio::test)]
async fn compact_join_aliases_map_to_compact_state_columns() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("lval", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v AS left_value,b.w AS right_value FROM {} a JOIN {} b ON a.k=b.k",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 50, "insert"),
            (2, "y", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,lval,sum_v from {} order by k", mv.table_name)
        )
        .await,
        vec![(1, 10, 50), (2, 20, 60), (3, 30, 70)]
    );
}

#[test_log::test(tokio::test)]
async fn r4c_residual() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    for (variant, left_alias, right_alias) in
        [("plain", "", ""), ("aliased", " AS lval", " AS sum_v")]
    {
        let a_name = format!("ivm_or2_a_{suffix}_{variant}");
        let b_name = format!("ivm_or2_b_{suffix}_{variant}");
        let mv_name = format!("ivm_or2_mv_{suffix}_{variant}");
        let a = create_source(&runtime, &dir, &a_name).await;
        let b_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("bg", DataType::Utf8, false),
            Field::new("v", DataType::Int64, true),
            Field::new(CHANGE_COLUMN, DataType::Utf8, false),
        ]));
        let b = runtime
            .create_table(
                IvmTableOptions::new(
                    b_name,
                    table_path(&dir, &format!("or2_b_{variant}")),
                    b_schema.clone(),
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column(CHANGE_COLUMN),
            )
            .await
            .unwrap();
        let b_batch = |rows: &[(i64, &str, i64, &str)]| {
            RecordBatch::try_new(
                b_schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
                ],
            )
            .unwrap()
        };
        let mv_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("lval", DataType::Int64, true),
            Field::new("sum_v", DataType::Int64, true),
            Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
            Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
        ]));
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    mv_name,
                    table_path(&dir, &format!("or2_mv_{variant}")),
                    mv_schema,
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_allow_fallback(false),
            )
            .await
            .unwrap();
        let statement = format!(
            "INSERT INTO {} SELECT a.k,a.v{left_alias},b.v{right_alias} FROM {} a JOIN {} b \
             ON a.k=b.k AND a.v+b.v>70",
            mv.table_name, a.table_name, b.table_name
        );
        let mv_rows = || async {
            read_triples_i64(
                runtime,
                &[&mv],
                &format!("select k,lval,sum_v from {} order by k", mv.table_name),
            )
            .await
        };
        let fresh_rows = || async {
            read_triples_i64(
                runtime,
                &[&a, &b],
                &format!(
                    "select a.k,a.v,b.v from {} a JOIN {} b ON a.k=b.k \
                     AND a.v+b.v>70 WHERE a.{CHANGE_COLUMN} <> 'delete' \
                     AND b.{CHANGE_COLUMN} <> 'delete'",
                    a.table_name, b.table_name
                ),
            )
            .await
        };
        a.append_batch(
            runtime.client(),
            source_batch(&[
                (1, "x", 10, "insert"),
                (2, "z", 20, "insert"),
                (3, "z", 30, "insert"),
            ]),
        )
        .await
        .unwrap();
        b.append_batch(
            runtime.client(),
            b_batch(&[
                (1, "y", 50, "insert"),
                (2, "y", 60, "insert"),
                (3, "q", 70, "insert"),
            ]),
        )
        .await
        .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "bootstrap", "{variant}");
        assert_eq!(mv_rows().await, vec![(2, 20, 60), (3, 30, 70)], "{variant}");
        assert_eq!(mv_rows().await, fresh_rows().await, "{variant}");

        // Lower a.v below the threshold, crossing it downwards.
        a.append_batch(runtime.client(), source_batch(&[(2, "z", 5, "insert")]))
            .await
            .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "incremental", "{variant}");
        assert_eq!(mv_rows().await, vec![(3, 30, 70)], "{variant}");
        assert_eq!(mv_rows().await, fresh_rows().await, "{variant}");

        // Lower b.v as well, leaving no matching row.
        b.append_batch(runtime.client(), b_batch(&[(3, "q", 15, "insert")]))
            .await
            .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "incremental", "{variant}");
        assert_eq!(mv_rows().await, Vec::new(), "{variant}");
        assert_eq!(mv_rows().await, fresh_rows().await, "{variant}");

        // New rows enter above the threshold.
        a.append_batch(
            runtime.client(),
            source_batch(&[(2, "z", 20, "insert"), (4, "z", 40, "insert")]),
        )
        .await
        .unwrap();
        b.append_batch(
            runtime.client(),
            b_batch(&[(3, "q", 70, "insert"), (4, "q", 50, "insert")]),
        )
        .await
        .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "incremental", "{variant}");
        assert_eq!(
            mv_rows().await,
            vec![(2, 20, 60), (3, 30, 70), (4, 40, 50)],
            "{variant}"
        );
        assert_eq!(mv_rows().await, fresh_rows().await, "{variant}");

        // Deleting a right row crosses the threshold downwards again.
        b.append_batch(runtime.client(), b_batch(&[(4, "q", 50, "delete")]))
            .await
            .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "incremental", "{variant}");
        assert_eq!(mv_rows().await, vec![(2, 20, 60), (3, 30, 70)], "{variant}");
        assert_eq!(mv_rows().await, fresh_rows().await, "{variant}");
    }
}

#[test_log::test(tokio::test)]
async fn r4c_agg() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("lval", DataType::Int64, true),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS k,SUM(COALESCE(a.v,0)+COALESCE(b.v,0)) AS lval,COUNT(*) AS sum_v FROM {} a FULL JOIN {} b ON a.k=b.k",
        mv.table_name, a.table_name, b.table_name
    );
    let rows = || async {
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,lval,sum_v from {} order by k", mv.table_name),
        )
        .await
    };
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 50, "insert"),
            (2, "y", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(rows().await, vec![(1, 240, 3)]);

    // Updating the right side and deleting a left row that still has a right
    // row exercises both sides of the derived FULL JOIN.
    b.append_batch(runtime.client(), b_batch(&[(2, "y", 100, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 280, 3)]);

    a.append_batch(runtime.client(), source_batch(&[(3, "z", 30, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 250, 3)]);

    a.append_batch(runtime.client(), source_batch(&[(4, "w", 40, "insert")]))
        .await
        .unwrap();
    b.append_batch(runtime.client(), b_batch(&[(4, "q", 80, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 370, 4)]);
}

#[test_log::test(tokio::test)]
async fn r4c_grouped() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("lval", DataType::Int64, true),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,SUM(COALESCE(a.v,0)+COALESCE(b.v,0)) AS lval,COUNT(*) AS sum_v FROM {} a FULL JOIN {} b ON a.k=b.k GROUP BY a.k",
        mv.table_name, a.table_name, b.table_name
    );
    let rows = || async {
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,lval,sum_v from {} order by k", mv.table_name),
        )
        .await
    };
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 50, "insert"),
            (2, "y", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(rows().await, vec![(1, 60, 1), (2, 80, 1), (3, 100, 1)]);

    b.append_batch(runtime.client(), b_batch(&[(2, "y", 100, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 60, 1), (2, 120, 1), (3, 100, 1)]);

    b.append_batch(runtime.client(), b_batch(&[(1, "y", 50, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 10, 1), (2, 120, 1), (3, 100, 1)]);

    a.append_batch(runtime.client(), source_batch(&[(4, "w", 40, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        rows().await,
        vec![(1, 10, 1), (2, 120, 1), (3, 100, 1), (4, 40, 1)]
    );

    b.append_batch(runtime.client(), b_batch(&[(4, "q", 80, "insert")]))
        .await
        .unwrap();
    a.append_batch(runtime.client(), source_batch(&[(2, "z", 25, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        rows().await,
        vec![(1, 10, 1), (2, 125, 1), (3, 100, 1), (4, 120, 1)]
    );
}

#[test_log::test(tokio::test)]
async fn r4b_wide_lookup_same() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["bg".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("lval", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("bonus", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.k,b.w FROM {} a LEFT JOIN {} b ON a.g=b.bg",
        mv.table_name, a.table_name, b.table_name
    );
    let rows = || async {
        read_quad_opt_i64(
            runtime,
            &mv,
            &format!(
                "select k,lval,sum_v,bonus from {} order by k",
                mv.table_name
            ),
        )
        .await
    };
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "x", 50, "insert"),
            (2, "z", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        rows().await,
        vec![
            (1, 10, Some(1), Some(50)),
            (2, 20, Some(2), Some(60)),
            (3, 30, Some(2), Some(60)),
        ]
    );

    // Updating the right payload changes every left row matching the key.
    b.append_batch(runtime.client(), b_batch(&[(2, "z", 65, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        rows().await,
        vec![
            (1, 10, Some(1), Some(50)),
            (2, 20, Some(2), Some(65)),
            (3, 30, Some(2), Some(65)),
        ]
    );

    // Updates on the left side move a row to another lookup key, and a new
    // matched pair is appended on both sides.
    a.append_batch(runtime.client(), source_batch(&[(1, "z", 15, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        rows().await,
        vec![
            (1, 15, Some(2), Some(65)),
            (2, 20, Some(2), Some(65)),
            (3, 30, Some(2), Some(65)),
        ]
    );

    a.append_batch(runtime.client(), source_batch(&[(4, "q", 40, "insert")]))
        .await
        .unwrap();
    b.append_batch(runtime.client(), b_batch(&[(4, "q", 75, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        rows().await,
        vec![
            (1, 15, Some(2), Some(65)),
            (2, 20, Some(2), Some(65)),
            (3, 30, Some(2), Some(65)),
            (4, 40, Some(4), Some(75)),
        ]
    );

    // An unmatched left row keeps NULLs in the right payload columns whose
    // physical names were renamed to avoid the carried left key.
    a.append_batch(runtime.client(), source_batch(&[(5, "u", 50, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        rows().await,
        vec![
            (1, 15, Some(2), Some(65)),
            (2, 20, Some(2), Some(65)),
            (3, 30, Some(2), Some(65)),
            (4, 40, Some(4), Some(75)),
            (5, 50, None, None),
        ]
    );
}

#[test_log::test(tokio::test)]
async fn r4b_derived_lookup_same_carried_key() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["bg".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,SUM(a.v + b.k) AS total FROM {} a LEFT JOIN {} b ON a.g=b.bg GROUP BY a.k",
        mv.table_name, a.table_name, b.table_name
    );
    let rows = || async {
        read_pairs_i64(
            runtime,
            &[&mv],
            &format!("select k,total from {} order by k", mv.table_name),
        )
        .await
    };
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "x", 50, "insert"),
            (2, "z", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(rows().await, vec![(1, 11), (2, 22), (3, 32)]);

    b.append_batch(runtime.client(), b_batch(&[(5, "z", 60, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 11), (2, 25), (3, 35)]);

    a.append_batch(runtime.client(), source_batch(&[(1, "x", 15, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 16), (2, 25), (3, 35)]);
}

#[test_log::test(tokio::test)]
async fn r4c_cross_join_same_named_payloads() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["bk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
        Field::new("n", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS k,SUM(a.v + b.v) AS s,COUNT(*) AS n FROM {} a CROSS JOIN {} b",
        mv.table_name, a.table_name, b.table_name
    );
    let rows = || async {
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,s,n from {} order by k", mv.table_name),
        )
        .await
    };
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[(1, 50, "insert"), (2, 60, "insert"), (3, 70, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(rows().await, vec![(1, 720, 9)]);

    b.append_batch(runtime.client(), b_batch(&[(2, 100, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 840, 9)]);
}

#[test_log::test(tokio::test)]
async fn r4c_having_avoids_incompatible_join_reuse() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    for (variant, join_kind) in [("full", "FULL JOIN"), ("inner", "JOIN")] {
        let a =
            create_source(runtime, &dir, &format!("ivm_or2_a_{suffix}_{variant}")).await;
        let b_schema = Arc::new(Schema::new(vec![
            Field::new("bk", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
            Field::new(CHANGE_COLUMN, DataType::Utf8, false),
        ]));
        let b = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_or2_b_{suffix}_{variant}"),
                    table_path(&dir, &format!("or2_b_{variant}")),
                    b_schema.clone(),
                )
                .with_primary_keys(vec!["bk".to_string()])
                .with_cdc_column(CHANGE_COLUMN),
            )
            .await
            .unwrap();
        let b_batch = |rows: &[(i64, i64, &str)]| {
            RecordBatch::try_new(
                b_schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
                ],
            )
            .unwrap()
        };
        let mv_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Int64, true),
            Field::new("n", DataType::Int64, true),
            Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
            Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
        ]));
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_or2_mv_{suffix}_{variant}"),
                    table_path(&dir, &format!("or2_mv_{variant}")),
                    mv_schema,
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_allow_fallback(false),
            )
            .await
            .unwrap();
        let statement = format!(
            "INSERT INTO {} SELECT a.k,SUM(a.v + b.v) AS s,COUNT(*) AS n \
             FROM {} a {join_kind} {} b ON a.k=b.bk GROUP BY a.k \
             HAVING SUM(a.v + b.v) > (\
               SELECT SUM(y.v) * 0.5 FROM {} x {join_kind} {} y ON x.k=y.bk\
             )",
            mv.table_name, a.table_name, b.table_name, a.table_name, b.table_name
        );
        let rows = || async {
            read_triples_i64(
                runtime,
                &[&mv],
                &format!("select k,s,n from {} order by k", mv.table_name),
            )
            .await
        };
        a.append_batch(
            runtime.client(),
            source_batch(&[
                (1, "x", 10, "insert"),
                (2, "z", 20, "insert"),
                (3, "z", 30, "insert"),
            ]),
        )
        .await
        .unwrap();
        b.append_batch(
            runtime.client(),
            b_batch(&[(1, 50, "insert"), (2, 60, "insert"), (3, 70, "insert")]),
        )
        .await
        .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "bootstrap", "{variant}");
        assert_eq!(rows().await, vec![(3, 100, 1)], "{variant}");

        b.append_batch(runtime.client(), b_batch(&[(2, 100, "update")]))
            .await
            .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "incremental", "{variant}");
        assert_eq!(rows().await, vec![(2, 120, 1)], "{variant}");
    }
}

#[test_log::test(tokio::test)]
async fn r4b_derived_lookup_drops_sole_carried_key_payload() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["bk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
        Field::new("n", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,SUM(b.w) AS s,COUNT(*) AS n FROM {} a LEFT JOIN {} b ON a.v=b.bk GROUP BY a.k",
        mv.table_name, a.table_name, b.table_name
    );
    let rows = || async {
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,s,n from {} order by k", mv.table_name),
        )
        .await
    };
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (10, 100, "insert"),
            (20, 200, "insert"),
            (30, 300, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(rows().await, vec![(1, 100, 1), (2, 200, 1), (3, 300, 1)]);
    let step = runtime
        .open_table(&format!("{}__ivm_step0", mv.table_name), &mv.namespace)
        .await
        .unwrap();
    let names: Vec<&str> = step
        .schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert!(names.contains(&"k"), "{names:?}");
    assert!(
        !names.contains(&"__ivm_left_k"),
        "the carried primary key must not be stored twice: {names:?}"
    );

    b.append_batch(runtime.client(), b_batch(&[(20, 250, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 100, 1), (2, 250, 1), (3, 300, 1)]);
}

#[test_log::test(tokio::test)]
async fn r4c_pair_filter_rebinds_after_widening() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    for (variant, right_value) in [("same", "v"), ("renamed", "w")] {
        let a =
            create_source(runtime, &dir, &format!("ivm_or2_a_{suffix}_{variant}")).await;
        let b_schema = Arc::new(Schema::new(vec![
            Field::new("bk", DataType::Int64, false),
            Field::new(right_value, DataType::Int64, false),
            Field::new(CHANGE_COLUMN, DataType::Utf8, false),
        ]));
        let b = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_or2_b_{suffix}_{variant}"),
                    table_path(&dir, &format!("or2_b_{variant}")),
                    b_schema.clone(),
                )
                .with_primary_keys(vec!["bk".to_string()])
                .with_cdc_column(CHANGE_COLUMN),
            )
            .await
            .unwrap();
        let b_batch = |rows: &[(i64, i64, &str)]| {
            RecordBatch::try_new(
                b_schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
                ],
            )
            .unwrap()
        };
        let mv_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Int64, true),
            Field::new("n", DataType::Int64, true),
            Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
            Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
        ]));
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_or2_mv_{suffix}_{variant}"),
                    table_path(&dir, &format!("or2_mv_{variant}")),
                    mv_schema,
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_allow_fallback(false),
            )
            .await
            .unwrap();
        let statement = format!(
            "INSERT INTO {} SELECT 1 AS k,SUM(a.v + b.{right_value}) AS s,COUNT(*) AS n \
             FROM {} a JOIN {} b ON a.k=b.bk AND a.v < b.{right_value}",
            mv.table_name, a.table_name, b.table_name
        );
        let rows = || async {
            read_triples_i64(
                runtime,
                &[&mv],
                &format!("select k,s,n from {} order by k", mv.table_name),
            )
            .await
        };
        a.append_batch(
            runtime.client(),
            source_batch(&[
                (1, "x", 10, "insert"),
                (2, "z", 20, "insert"),
                (3, "z", 30, "insert"),
            ]),
        )
        .await
        .unwrap();
        b.append_batch(
            runtime.client(),
            b_batch(&[(1, 50, "insert"), (2, 60, "insert"), (3, 70, "insert")]),
        )
        .await
        .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "bootstrap", "{variant}");
        assert_eq!(rows().await, vec![(1, 240, 3)], "{variant}");

        b.append_batch(runtime.client(), b_batch(&[(2, 5, "update")]))
            .await
            .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "incremental", "{variant}");
        assert_eq!(rows().await, vec![(1, 160, 2)], "{variant}");
    }
}

#[test_log::test(tokio::test)]
async fn r4c_lookup_rejects_wrong_side_reuse() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    for (variant, payload) in [("same", "v"), ("renamed", "rv")] {
        let a =
            create_source(runtime, &dir, &format!("ivm_or2_a_{suffix}_{variant}")).await;
        let b_schema = Arc::new(Schema::new(vec![
            Field::new("bg", DataType::Utf8, false),
            Field::new(payload, DataType::Int64, false),
            Field::new("w", DataType::Int64, false),
            Field::new(CHANGE_COLUMN, DataType::Utf8, false),
        ]));
        let b = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_or2_b_{suffix}_{variant}"),
                    table_path(&dir, &format!("or2_b_{variant}")),
                    b_schema.clone(),
                )
                .with_primary_keys(vec!["bg".to_string()])
                .with_cdc_column(CHANGE_COLUMN),
            )
            .await
            .unwrap();
        let b_batch = |rows: &[(&str, i64, i64, &str)]| {
            RecordBatch::try_new(
                b_schema.clone(),
                vec![
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))),
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
                ],
            )
            .unwrap()
        };
        let mv_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Int64, true),
            Field::new("n", DataType::Int64, true),
            Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
            Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
        ]));
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_or2_mv_{suffix}_{variant}"),
                    table_path(&dir, &format!("or2_mv_{variant}")),
                    mv_schema,
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_allow_fallback(false),
            )
            .await
            .unwrap();
        let statement = format!(
            "INSERT INTO {} SELECT a.k,SUM(b.{payload} + b.w) AS s,COUNT(*) AS n \
             FROM {} a LEFT JOIN {} b ON a.g=b.bg GROUP BY a.k \
             HAVING SUM(b.{payload} + b.w) > (\
               SELECT SUM(x.v + y.w) * 0.9 FROM {} x LEFT JOIN {} y ON x.g=y.bg\
             )",
            mv.table_name, a.table_name, b.table_name, a.table_name, b.table_name
        );
        let rows = || async {
            read_triples_i64(
                runtime,
                &[&mv],
                &format!("select k,s,n from {} order by k", mv.table_name),
            )
            .await
        };
        a.append_batch(
            runtime.client(),
            source_batch(&[
                (1, "x", 10, "insert"),
                (2, "y", 20, "insert"),
                (3, "z", 30, "insert"),
            ]),
        )
        .await
        .unwrap();
        b.append_batch(
            runtime.client(),
            b_batch(&[
                ("x", 50, 1, "insert"),
                ("y", 60, 1, "insert"),
                ("z", 70, 1, "insert"),
            ]),
        )
        .await
        .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "bootstrap", "{variant}");
        assert_eq!(rows().await, vec![(2, 61, 1), (3, 71, 1)], "{variant}");

        a.append_batch(runtime.client(), source_batch(&[(1, "x", 20, "update")]))
            .await
            .unwrap();
        let execution = executor.execute(&statement).await.unwrap();
        assert_eq!(execution.action.label(), "incremental", "{variant}");
        assert_eq!(rows().await, vec![(3, 71, 1)], "{variant}");
    }
}

#[test_log::test(tokio::test)]
async fn r4b_direct_compact_lookup_keeps_compact_layout() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["bg".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(&str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap()
    };
    let mv_schema = lakesoul_ivm::lookup_join_view_schema_for(
        &source_schema(),
        &b_schema,
        &["k".to_string()],
        &["bg".to_string()],
        &["g".to_string()],
        &lakesoul_ivm::JoinKeyExprs::default(),
        "k",
        "w",
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.g,a.k,b.w FROM {} a LEFT JOIN {} b ON a.g=b.bg",
        mv.table_name, a.table_name, b.table_name
    );
    let rows = || async {
        read_triples_i64(
            runtime,
            &[&mv],
            &format!(
                "select k,left_value,right_value from {} order by k",
                mv.table_name
            ),
        )
        .await
    };
    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "x", 10, "insert"), (2, "x", 20, "insert")]),
    )
    .await
    .unwrap();
    b.append_batch(runtime.client(), b_batch(&[("x", 50, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(rows().await, vec![(1, 1, 50), (2, 2, 50)]);

    b.append_batch(runtime.client(), b_batch(&[("x", 70, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(rows().await, vec![(1, 1, 70), (2, 2, 70)]);
}

#[test_log::test(tokio::test)]
async fn inner_to_semi_left_payload_sharing_right_key_name() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["v".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v FROM {} a JOIN {} b ON a.k=b.v",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 10, "insert"),
            (2, "y", 20, "insert"),
            (3, "q", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_key_sum_mv(runtime, &mv).await,
        vec![(1, 10), (2, 20), (3, 30)]
    );
}

#[test_log::test(tokio::test)]
async fn r3_lookup() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["bg".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("lval", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.w FROM {} a LEFT JOIN {} b ON a.g=b.bg",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "x", 50, "insert"),
            (2, "z", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,lval,sum_v from {} order by k", mv.table_name)
        )
        .await,
        vec![(1, 10, 50), (2, 20, 60), (3, 30, 60)]
    );
}

#[test_log::test(tokio::test)]
async fn r3_window() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k,SUM(v) OVER (PARTITION BY g) AS total FROM {}",
        mv.table_name, a.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_key_sum_mv(runtime, &mv).await,
        vec![(1, 10), (2, 50), (3, 50)]
    );
}

#[test_log::test(tokio::test)]
async fn r3_full_dup() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("lval", DataType::Int64, true),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, true),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.v FROM {} a FULL JOIN {} b ON a.k=b.k",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 50, "insert"),
            (2, "y", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,lval,sum_v from {} order by k", mv.table_name)
        )
        .await,
        vec![(1, 10, 50), (2, 20, 60), (3, 30, 70)]
    );
}

#[test_log::test(tokio::test)]
async fn r3_semi_inc() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["w".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,b.w AS price FROM {} a JOIN {} b ON a.v=b.w",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 10, "insert"),
            (2, "y", 20, "insert"),
            (3, "q", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_key_sum_mv(runtime, &mv).await,
        vec![(1, 10), (2, 20), (3, 30)]
    );
    b.append_batch(
        runtime.client(),
        b_batch(&[(1, "y", 10, "delete"), (4, "z", 40, "insert")]),
    )
    .await
    .unwrap();
    a.append_batch(runtime.client(), source_batch(&[(2, "z", 40, "update")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_key_sum_mv(runtime, &mv).await, vec![(2, 40), (3, 30)]);
}

#[test_log::test(tokio::test)]
async fn r3_full_inc() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["w".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS k, SUM(COALESCE(a.v,0)+COALESCE(b.v,0)) AS sum_v FROM {} a FULL JOIN {} b ON a.v=b.v",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 10, "insert"),
            (2, "y", 20, "insert"),
            (3, "q", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_key_sum_mv(runtime, &mv).await, vec![(1, 66)]);
    b.append_batch(
        runtime.client(),
        b_batch(&[(10, "x", 10, "update"), (20, "x", 40, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_key_sum_mv(runtime, &mv).await, vec![(1, 95)]);
    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "x", 10, "delete"), (2, "z", 4, "update")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_key_sum_mv(runtime, &mv).await, vec![(1, 69)]);
}

#[test_log::test(tokio::test)]
async fn r3_reorder() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("lval", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,b.w AS left_value,a.v AS right_value FROM {} a JOIN {} b ON a.k=b.k",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 50, "insert"),
            (2, "y", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,lval,sum_v from {} order by k", mv.table_name)
        )
        .await,
        vec![(1, 50, 10), (2, 60, 20), (3, 70, 30)]
    );
}

#[test_log::test(tokio::test)]
async fn r3_outer_inc() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["w".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("preserved", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.v FROM {} a LEFT JOIN {} b ON a.v=b.v",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 10, "insert"),
            (2, "y", 20, "insert"),
            (3, "q", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_pairs_i64(
            runtime,
            &[&mv],
            &format!(
                "select k, coalesce(sum_v,0) from {} order by k",
                mv.table_name
            )
        )
        .await,
        vec![(1, 0), (2, 0), (3, 0)]
    );
    b.append_batch(
        runtime.client(),
        b_batch(&[(10, "y", 10, "update"), (30, "q", 50, "insert")]),
    )
    .await
    .unwrap();
    assert_eq!(
        executor.execute(&statement).await.unwrap().action.label(),
        "incremental"
    );
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!(
                "select k,preserved,coalesce(sum_v,-1) from {} order by k",
                mv.table_name
            )
        )
        .await,
        vec![(1, 10, 10), (2, 20, -1), (3, 30, 30)]
    );
}

#[test_log::test(tokio::test)]
async fn r3b_legacy() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let keys = vec!["k".to_string()];
    let mv_schema = lakesoul_ivm::full_join_view_schema_for(
        &source_schema(),
        &b_schema,
        &keys,
        &keys,
        &keys,
        "v",
        "v",
    )
    .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(lakesoul_ivm::keyed_join_output_primary_keys(&keys, &keys))
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.v FROM {} a FULL JOIN {} b ON a.k=b.k",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 50, "insert"),
            (2, "y", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!(
                "select k,left_value,right_value from {} order by k",
                mv.table_name
            )
        )
        .await,
        vec![(1, 10, 50), (2, 20, 60), (3, 30, 70)]
    );
}

#[test_log::test(tokio::test)]
async fn r3b_dup() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["bg".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("lval", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.w FROM {} a LEFT JOIN {} b ON a.g=b.bg",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 10, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "x", 50, "insert"),
            (2, "z", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,lval,sum_v from {} order by k", mv.table_name)
        )
        .await,
        vec![(1, 10, 50), (2, 10, 60), (3, 30, 60)]
    );
}

#[test_log::test(tokio::test)]
async fn r3b_update() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["bg".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("lval", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.w FROM {} a LEFT JOIN {} b ON a.g=b.bg",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "x", 50, "insert"),
            (2, "z", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    a.append_batch(runtime.client(), source_batch(&[(1, "x", 99, "update")]))
        .await
        .unwrap();
    assert_eq!(
        executor.execute(&statement).await.unwrap().action.label(),
        "incremental"
    );
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,lval,sum_v from {} order by k", mv.table_name)
        )
        .await,
        vec![(1, 99, 50), (2, 20, 60), (3, 30, 60)]
    );
}

#[test_log::test(tokio::test)]
async fn r3b_right() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["bg".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("lval", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.w FROM {} b RIGHT JOIN {} a ON a.g=b.bg",
        mv.table_name, b.table_name, a.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "x", 50, "insert"),
            (2, "z", 60, "insert"),
            (3, "q", 70, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!("select k,lval,sum_v from {} order by k", mv.table_name)
        )
        .await,
        vec![(1, 10, 50), (2, 20, 60), (3, 30, 60)]
    );
}

/// A wide FULL JOIN keeps same-named payloads from the two sides in distinct
/// physical columns while the common key remains the nullable left key.
#[test_log::test(tokio::test)]
async fn full_join_wide_same_named_payloads_use_distinct_columns() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_wfj_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_wfj_b_{suffix}"),
                table_path(&dir, "wfj_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("lval", DataType::Int64, true),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("ag", DataType::Utf8, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_wfj_mv_{suffix}"),
                table_path(&dir, "wfj_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k,a.v,b.v,a.g FROM {} a FULL JOIN {} b ON a.k=b.k",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "x", 10, "insert"), (2, "z", 20, "insert")]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[(1, "y", 50, "insert"), (3, "q", 60, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_triples_i64(
            runtime,
            &[&mv],
            &format!(
                "select coalesce(k,-1), coalesce(lval,-1), coalesce(sum_v,-1) \
                 from {} order by 1",
                mv.table_name
            )
        )
        .await,
        vec![(-1, -1, 60), (1, 10, 50), (2, 20, -1)]
    );
}

/// A two-source inner join with a disjunctive cross-side residual (the Q19
/// shape): the pair filter materializes the referenced side columns and
/// maintains the join incrementally.
#[test_log::test(tokio::test)]
async fn two_source_join_with_disjunctive_residual_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_or2_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("bg", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_b_{suffix}"),
                table_path(&dir, "or2_b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_or2_mv_{suffix}"),
                table_path(&dir, "or2_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.g, SUM(a.v + b.w) AS sum_v \
         FROM {} a JOIN {} b ON a.k = b.k \
         WHERE (a.g = 'x' AND b.bg = 'y') OR (a.g = 'z' AND b.w > 3) \
         GROUP BY a.g",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[
            (1, "y", 5, "insert"),
            (2, "y", 7, "insert"),
            (3, "q", 9, "insert"),
        ]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 15), ("z".to_string(), 66)]
    );

    a.append_batch(runtime.client(), source_batch(&[(4, "x", 100, "insert")]))
        .await
        .unwrap();
    b.append_batch(runtime.client(), b_batch(&[(4, "y", 2, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 117), ("z".to_string(), 66)]
    );

    b.append_batch(runtime.client(), b_batch(&[(1, "y", 5, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 102), ("z".to_string(), 66)]
    );
}

async fn read_promo_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, Option<f64>)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select id, promo from mv order by id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let promos = batch
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                if promos.is_null(row) {
                    None
                } else {
                    Some(promos.value(row))
                },
            ));
        }
    }
    rows
}

/// The Q14 shape: a global computed aggregate (a division of two sums)
/// over a derived pair join with differently named keys.
#[test_log::test(tokio::test)]
async fn global_division_over_join_with_differently_named_keys_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q14_f_{suffix}"),
                table_path(&dir, "q14_fact"),
                source_schema_w_date(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let dim = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q14_d_{suffix}"),
                table_path(&dir, "q14_dim"),
                dim_schema_dk(),
            )
            .with_primary_keys(vec!["dk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("promo", DataType::Float64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q14_mv_{suffix}"),
                table_path(&dir, "q14_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS id, \
         100.0 * SUM(CASE WHEN d.g LIKE 'PROMO%' THEN f.w ELSE 0 END) / SUM(f.w) AS promo \
         FROM {} f JOIN {} d ON f.k = d.dk",
        mv.table_name, fact.table_name, dim.table_name
    );

    fact.append_batch(
        runtime.client(),
        source_batch_w_date(&[
            (1, "a", 30, 9282, "insert"),
            (2, "a", 70, 9282, "insert"),
        ]),
    )
    .await
    .unwrap();
    dim.append_batch(
        runtime.client(),
        dim_batch_dk(&[(1, "PROMO X", 0, "insert"), (2, "REGULAR", 0, "insert")]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    // 100 * 30 / 100 = 30 exactly.
    let got = read_promo_mv(runtime, &mv).await;
    assert_eq!(got, vec![(1, Some(30.0))], "bootstrap promo: {got:?}");

    dim.append_batch(
        runtime.client(),
        dim_batch_dk(&[(2, "PROMO Y", 0, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    let got = read_promo_mv(runtime, &mv).await;
    assert_eq!(got, vec![(1, Some(100.0))], "incremental promo: {got:?}");
}

fn q14_fact_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("amt", DataType::Decimal128(15, 2), false),
        Field::new("disc", DataType::Decimal128(15, 2), false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q14_fact_batch(rows: &[(i64, i128, i128, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q14_fact_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(
                Decimal128Array::from_iter_values(rows.iter().map(|row| row.1))
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from_iter_values(rows.iter().map(|row| row.2))
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
            ),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap()
}

/// The Q14 decimal shape: sums of `CAST(price * (1 - disc) AS
/// DECIMAL(18,2))` divided.  The maintained result must match the full
/// query's `Float64` division bit for bit.
#[test_log::test(tokio::test)]
async fn global_decimal_division_over_join_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let fact = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q14d_f_{suffix}"),
                table_path(&dir, "q14d_fact"),
                q14_fact_schema(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let dim = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q14d_d_{suffix}"),
                table_path(&dir, "q14d_dim"),
                dim_schema_dk(),
            )
            .with_primary_keys(vec!["dk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("promo", DataType::Float64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q14d_mv_{suffix}"),
                table_path(&dir, "q14d_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS id, * FROM (\
         SELECT 100.00 * SUM(CASE WHEN d.g LIKE 'PROMO%' THEN CAST(f.amt * (1 - f.disc) AS DECIMAL(18,2)) ELSE 0 END) \
         / SUM(CAST(f.amt * (1 - f.disc) AS DECIMAL(18,2))) AS promo \
         FROM {} f, {} d WHERE f.k = d.dk) q",
        mv.table_name, fact.table_name, dim.table_name
    );
    // amt/disc are stored scaled by 100.
    fact.append_batch(
        runtime.client(),
        q14_fact_batch(&[
            (1, 100000, 6, "insert"),
            (2, 33333, 6, "insert"),
            (3, 77777, 11, "insert"),
        ]),
    )
    .await
    .unwrap();
    dim.append_batch(
        runtime.client(),
        dim_batch_dk(&[
            (1, "PROMO X", 0, "insert"),
            (2, "REGULAR", 0, "insert"),
            (3, "REGULAR", 0, "insert"),
        ]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let got = read_promo_mv(runtime, &mv).await;

    let context = SessionContext::new();
    context
        .register_table("f", Arc::new(runtime.table_provider(&fact)))
        .unwrap();
    context
        .register_table("d", Arc::new(runtime.table_provider(&dim)))
        .unwrap();
    let batches = context
        .sql(
            "select 100.00 * sum(case when d.g like 'PROMO%' then cast(f.amt * (1 - f.disc) as decimal(18,2)) else 0 end) \
             / sum(cast(f.amt * (1 - f.disc) as decimal(18,2))) from f join d on f.k = d.dk \
             where f.op <> 'delete' and d.op <> 'delete'",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let full = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Float64Array>()
        .unwrap()
        .value(0);
    assert_eq!(
        got,
        vec![(1, Some(full))],
        "maintained promo {got:?} != full {full:?} (bits {:?} vs {:?})",
        got.first().and_then(|row| row.1).map(f64::to_bits),
        full.to_bits()
    );
}

/// A target schema for a grouped `g -> sum_v` aggregate.
fn grouped_sum_target_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]))
}

async fn read_key_value_mv(
    runtime: &IvmRuntime,
    mv: &IvmTable,
    value_column: &str,
) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql(&format!("select k, \"{value_column}\" from mv order by k"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((keys.value(row), values.value(row)));
        }
    }
    rows
}

async fn read_k_g_v_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select k, g, v from mv order by k")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let groups = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                keys.value(row),
                groups.value(row).to_string(),
                values.value(row),
            ));
        }
    }
    rows
}

/// A left payload that shares its name with the right join key must stay a
/// separate payload; only the right key maps onto the left key column.
#[test_log::test(tokio::test)]
async fn left_payload_sharing_the_right_key_name_is_not_rewritten() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_sharekey_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sharekey_b_{suffix}"),
                table_path(&dir, "b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["v".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap()
    };
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sharekey_mv_{suffix}"),
                table_path(&dir, "mv"),
                grouped_sum_target_schema(),
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.g, SUM(a.v + b.w) AS sum_v \
         FROM {} a JOIN {} b ON a.k = b.v GROUP BY a.g",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[(1, 5, "insert"), (2, 7, "insert"), (3, 9, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 15), ("z".to_string(), 66)]
    );

    a.append_batch(runtime.client(), source_batch(&[(2, "z", 21, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 15), ("z".to_string(), 67)]
    );
}

/// A left join selecting a padded-side right key keeps NULL for unmatched
/// rows instead of reading the preserved left key.
#[test_log::test(tokio::test)]
async fn outer_join_materializes_the_padded_right_key() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_padkey_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_padkey_b_{suffix}"),
                table_path(&dir, "b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap()
    };
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_padkey_mv_{suffix}"),
                table_path(&dir, "mv"),
                grouped_sum_target_schema(),
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.g, SUM(COALESCE(b.v, 0)) AS sum_v \
         FROM {} a LEFT JOIN {} b ON a.v = b.v GROUP BY a.g",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[(1, 5, "insert"), (2, 7, "insert"), (3, 9, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 0), ("z".to_string(), 0)]
    );

    // The second right row now matches a.v = 20, so z gains 20 while x stays
    // padded at 0.
    b.append_batch(runtime.client(), b_batch(&[(2, 20, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 0), ("z".to_string(), 20)]
    );
}

/// An inner join collapsed to a semi view must match on the actual right key
/// and materialize the matched key under the left key name, both aliased and
/// through a projection sink.
#[test_log::test(tokio::test)]
async fn inner_join_to_semi_carries_the_right_key() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_semikey_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_semikey_b_{suffix}"),
                table_path(&dir, "b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["w".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap()
    };
    let mut cases = Vec::new();
    for (tag, select, target_value) in [
        (
            "aliased",
            "SELECT a.k, b.w AS v FROM {a} a JOIN {b} b ON a.v = b.w",
            "v",
        ),
        (
            "unaliased",
            "SELECT a.k, b.w FROM {a} a JOIN {b} b ON a.v = b.w",
            "w",
        ),
    ] {
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new(target_value, DataType::Int64, false),
            Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
            Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
        ]));
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_semikey_{tag}_{suffix}"),
                    table_path(&dir, tag),
                    target_schema,
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_allow_fallback(false),
            )
            .await
            .unwrap();
        let select = select
            .replace("{a}", &a.table_name)
            .replace("{b}", &b.table_name);
        let statement = format!("INSERT INTO {} {select}", mv.table_name);
        cases.push((tag, target_value, mv, statement));
    }
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[(1, 10, "insert"), (2, 20, "insert"), (3, 30, "insert")]),
    )
    .await
    .unwrap();
    for (tag, target_value, mv, statement) in &cases {
        let execution = executor.execute(statement).await.unwrap();
        assert_eq!(execution.action.label(), "bootstrap", "{tag}");
        assert_eq!(
            read_key_value_mv(runtime, mv, target_value).await,
            vec![(1, 10), (2, 20), (3, 30)],
            "{tag}"
        );
    }

    // Moving the left key away from every right key removes the row through
    // the semi rewrite's right-key matching.
    a.append_batch(runtime.client(), source_batch(&[(1, "x", 40, "insert")]))
        .await
        .unwrap();
    for (tag, target_value, mv, statement) in &cases {
        let execution = executor.execute(statement).await.unwrap();
        assert_eq!(execution.action.label(), "incremental", "{tag}");
        assert_eq!(
            read_key_value_mv(runtime, mv, target_value).await,
            vec![(2, 20), (3, 30)],
            "{tag}"
        );
    }
}

/// A cross-side residual that reads either join key validates and refreshes.
#[test_log::test(tokio::test)]
async fn residual_referencing_each_join_key_validates_and_refreshes() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_reskey_a_{suffix}")).await;
    let b_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let b = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_reskey_b_{suffix}"),
                table_path(&dir, "b"),
                b_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let b_batch = |rows: &[(i64, i64, &str)]| {
        RecordBatch::try_new(
            b_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap()
    };
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_reskey_mv_{suffix}"),
                table_path(&dir, "mv"),
                grouped_sum_target_schema(),
            )
            .with_primary_keys(vec!["g".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.g, SUM(a.v + b.w) AS sum_v \
         FROM {} a JOIN {} b ON a.k = b.k \
         AND a.v + b.w > a.k AND a.v + b.w > b.k GROUP BY a.g",
        mv.table_name, a.table_name, b.table_name
    );
    a.append_batch(
        runtime.client(),
        source_batch(&[
            (1, "x", 10, "insert"),
            (2, "z", 20, "insert"),
            (3, "z", 30, "insert"),
        ]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        b_batch(&[(1, 5, "insert"), (2, 7, "insert"), (3, 9, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 15), ("z".to_string(), 66)]
    );

    b.append_batch(runtime.client(), b_batch(&[(1, 0, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_mv(runtime, &mv).await,
        vec![("x".to_string(), 10), ("z".to_string(), 66)]
    );
}

/// A computed single-aggregate scalar subquery scales the average once and
/// re-evaluates when the average changes.
#[test_log::test(tokio::test)]
async fn computed_single_aggregate_scalar_subquery_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let a = create_source(&runtime, &dir, &format!("ivm_scaled_a_{suffix}")).await;
    let b = create_source(&runtime, &dir, &format!("ivm_scaled_b_{suffix}")).await;
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_scaled_mv_{suffix}"),
                table_path(&dir, "mv"),
                semi_anti_mv_schema_for(
                    &source_schema(),
                    &["k".to_string(), "g".to_string(), "v".to_string()],
                )
                .unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT a.k, a.g, a.v FROM {} a \
         WHERE a.v < (SELECT 0.2 * AVG(b.v) FROM {} b WHERE b.k = a.k)",
        mv.table_name, a.table_name, b.table_name
    );
    // AVG(b.v) = 100, so the threshold is 20: x=10 passes, x=50 does not.
    // Scaling twice would drop x=10; using the raw average would keep x=50.
    a.append_batch(
        runtime.client(),
        source_batch(&[(1, "a", 10, "insert"), (2, "a", 50, "insert")]),
    )
    .await
    .unwrap();
    b.append_batch(
        runtime.client(),
        source_batch(&[(1, "b", 100, "insert"), (2, "b", 100, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_k_g_v_mv(runtime, &mv).await,
        vec![(1, "a".to_string(), 10)]
    );

    // Raising the second key's average to 300 moves its threshold to 60, so
    // the x=50 row now passes.
    b.append_batch(runtime.client(), source_batch(&[(2, "b", 300, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_k_g_v_mv(runtime, &mv).await,
        vec![(1, "a".to_string(), 10), (2, "a".to_string(), 50)]
    );
}

/// A fully qualified scalar-subquery relation (`catalog.schema.table`) must
/// register in its own catalog for both planning validation and refresh.
#[test_log::test(tokio::test)]
async fn qualified_scalar_relation_registers_in_planning_and_refresh() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source =
        create_source(&runtime, &dir, &format!("ivm_qscalar_src_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_qscalar_dim_{suffix}")).await;
    let output_columns = vec!["k".to_string(), "g".to_string(), "v".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_qscalar_mv_{suffix}"),
                table_path(&dir, "mv"),
                row_mv_schema_for(&source_schema(), &output_columns).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let qualified = "other_catalog.public.dim".to_string();
    let view = RowView::new(
        format!("ivm_qscalar_row_{suffix}"),
        source.clone(),
        mv.clone(),
    )
    .with_output_columns(output_columns)
    .with_filter(format!("v > (SELECT avg(v) FROM {qualified})"))
    .with_scalar(RowScalarView {
        tables: vec![(qualified, dim.clone())],
        values: Vec::new(),
    });
    source
        .append_batch(
            runtime.client(),
            source_batch(&[
                (1, "a", 10, "insert"),
                (2, "a", 20, "insert"),
                (3, "a", 30, "insert"),
            ]),
        )
        .await
        .unwrap();
    dim.append_batch(runtime.client(), source_batch(&[(1, "b", 15, "insert")]))
        .await
        .unwrap();

    runtime.refresh_row(&view).await.unwrap().unwrap();
    assert_eq!(
        read_k_g_v_mv(&runtime, &mv).await,
        vec![(2, "a".to_string(), 20), (3, "a".to_string(), 30),]
    );

    dim.append_batch(runtime.client(), source_batch(&[(1, "b", 25, "insert")]))
        .await
        .unwrap();
    runtime.refresh_row(&view).await.unwrap().unwrap();
    assert_eq!(
        read_k_g_v_mv(&runtime, &mv).await,
        vec![(3, "a".to_string(), 30)]
    );

    runtime.rebuild_row(&view).await.unwrap();
    assert_eq!(
        read_k_g_v_mv(&runtime, &mv).await,
        vec![(3, "a".to_string(), 30)]
    );
}

fn q18_customer_batch(rows: &[(i64, &str, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("ck", DataType::Int64, false),
            Field::new("nm", DataType::Utf8, false),
            Field::new(CHANGE_COLUMN, DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

fn q18_orders_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ok", DataType::Int64, false),
        Field::new("ck", DataType::Int64, false),
        Field::new("price", DataType::Int64, false),
        Field::new("odate", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q18_orders_batch(rows: &[(i64, i64, i64, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q18_orders_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.4))),
        ],
    )
    .unwrap()
}

fn q18_lineitem_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ok", DataType::Int64, false),
        Field::new("ln", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q18_lineitem_batch(rows: &[(i64, i64, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q18_lineitem_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
        ],
    )
    .unwrap()
}

async fn read_q18_mv(
    runtime: &IvmRuntime,
    mv: &IvmTable,
) -> Vec<(String, i64, i64, i64, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select nm, ck, ok, odate, price, sum_qty from mv order by ok")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let nms = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ints: Vec<&Int64Array> = (1..6)
            .map(|i| {
                batch
                    .column(i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
            })
            .collect();
        for row in 0..batch.num_rows() {
            rows.push((
                nms.value(row).to_string(),
                ints[0].value(row),
                ints[1].value(row),
                ints[2].value(row),
                ints[3].value(row),
                ints[4].value(row),
            ));
        }
    }
    rows
}

/// The Q18 shape: an `IN` over a HAVING aggregate subquery decorrelates to
/// a semi join against a grouped aggregate; the outer aggregate then reads
/// a three-table join plus that semi step.
#[test_log::test(tokio::test)]
async fn aggregate_over_semi_join_with_having_subquery_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let customer = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q18_c_{suffix}"),
                table_path(&dir, "q18_c"),
                Arc::new(Schema::new(vec![
                    Field::new("ck", DataType::Int64, false),
                    Field::new("nm", DataType::Utf8, false),
                    Field::new(CHANGE_COLUMN, DataType::Utf8, false),
                ])),
            )
            .with_primary_keys(vec!["ck".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let orders = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q18_o_{suffix}"),
                table_path(&dir, "q18_o"),
                q18_orders_schema(),
            )
            .with_primary_keys(vec!["ok".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let lineitem = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q18_l_{suffix}"),
                table_path(&dir, "q18_l"),
                q18_lineitem_schema(),
            )
            .with_primary_keys(vec!["ok".to_string(), "ln".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("nm", DataType::Utf8, false),
        Field::new("ck", DataType::Int64, false),
        Field::new("ok", DataType::Int64, false),
        Field::new("odate", DataType::Int64, false),
        Field::new("price", DataType::Int64, false),
        Field::new("sum_qty", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q18_mv_{suffix}"),
                table_path(&dir, "q18_mv"),
                mv_schema,
            )
            .with_primary_keys(vec![
                "nm".to_string(),
                "ck".to_string(),
                "ok".to_string(),
                "odate".to_string(),
                "price".to_string(),
            ])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT c.nm, c.ck, o.ok, o.odate, o.price, SUM(l.qty) AS sum_qty \
         FROM {} c JOIN {} o ON o.ck = c.ck JOIN {} l ON l.ok = o.ok \
         WHERE o.ok IN (SELECT l2.ok FROM {} l2 GROUP BY l2.ok HAVING SUM(l2.qty) > 300) \
         GROUP BY c.nm, c.ck, o.ok, o.odate, o.price",
        mv.table_name,
        customer.table_name,
        orders.table_name,
        lineitem.table_name,
        lineitem.table_name
    );

    customer
        .append_batch(
            runtime.client(),
            q18_customer_batch(&[(1, "Alice", "insert")]),
        )
        .await
        .unwrap();
    orders
        .append_batch(
            runtime.client(),
            q18_orders_batch(&[
                (10, 1, 100, 19000, "insert"),
                (11, 1, 200, 19001, "insert"),
            ]),
        )
        .await
        .unwrap();
    lineitem
        .append_batch(
            runtime.client(),
            q18_lineitem_batch(&[
                (10, 1, 200, "insert"),
                (10, 2, 200, "insert"),
                (11, 1, 100, "insert"),
                (11, 2, 100, "insert"),
            ]),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_q18_mv(runtime, &mv).await,
        vec![("Alice".to_string(), 1, 10, 19000, 100, 400)]
    );

    // Order 11 crosses the HAVING threshold; order 10 drops back under it.
    lineitem
        .append_batch(
            runtime.client(),
            q18_lineitem_batch(&[(11, 3, 150, "insert"), (10, 2, 200, "delete")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_q18_mv(runtime, &mv).await,
        vec![("Alice".to_string(), 1, 11, 19001, 200, 350)]
    );
}

fn q17_part_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("brand", DataType::Utf8, false),
        Field::new("container", DataType::Utf8, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q17_part_batch(rows: &[(i64, &str, &str, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q17_part_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
        ],
    )
    .unwrap()
}

fn q17_lineitem_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ok", DataType::Int64, false),
        Field::new("ln", DataType::Int64, false),
        Field::new("pk", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
        Field::new("price", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q17_lineitem_batch(rows: &[(i64, i64, i64, i64, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q17_lineitem_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.4))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.5))),
        ],
    )
    .unwrap()
}

/// The Q17 shape: a correlated scalar aggregate (`qty < (SELECT avg(qty)
/// ... WHERE pk = p.pk)`) decorrelates to a semi join against a grouped
/// average, with the comparison as the join's residual filter.
#[test_log::test(tokio::test)]
async fn global_aggregate_over_correlated_scalar_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let part = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q17_p_{suffix}"),
                table_path(&dir, "q17_p"),
                q17_part_schema(),
            )
            .with_primary_keys(vec!["pk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let lineitem = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q17_l_{suffix}"),
                table_path(&dir, "q17_l"),
                q17_lineitem_schema(),
            )
            .with_primary_keys(vec!["ok".to_string(), "ln".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("promo", DataType::Float64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q17_mv_{suffix}"),
                table_path(&dir, "q17_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS id, SUM(l.price) / 7.0 AS promo \
         FROM {} l, {} p \
         WHERE p.pk = l.pk AND p.brand = 'Brand#23' AND p.container = 'MED BOX' \
           AND l.qty < (SELECT avg(l2.qty) FROM {} l2 WHERE l2.pk = p.pk)",
        mv.table_name, lineitem.table_name, part.table_name, lineitem.table_name
    );

    part.append_batch(
        runtime.client(),
        q17_part_batch(&[
            (1, "Brand#23", "MED BOX", "insert"),
            (2, "Brand#99", "MED BOX", "insert"),
        ]),
    )
    .await
    .unwrap();
    lineitem
        .append_batch(
            runtime.client(),
            q17_lineitem_batch(&[
                (1, 1, 1, 10, 100, "insert"),
                (1, 2, 1, 20, 200, "insert"),
                (1, 3, 1, 30, 300, "insert"),
                (2, 1, 2, 1, 999, "insert"),
            ]),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_promo_mv(runtime, &mv).await,
        vec![(1, Some(100.0 / 7.0))]
    );

    // The new line lowers part 1's average to 16.25, so its own row (qty 5)
    // now passes the comparison too.
    lineitem
        .append_batch(
            runtime.client(),
            q17_lineitem_batch(&[(1, 4, 1, 5, 50, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_promo_mv(runtime, &mv).await,
        vec![(1, Some(150.0 / 7.0))]
    );
}

fn q02_schema(name: &str) -> SchemaRef {
    let field = |n: &str, t: DataType| Field::new(n, t, false);
    let fields = match name {
        "part" => vec![
            field("pk", DataType::Int64),
            field("mfgr", DataType::Utf8),
            field("size", DataType::Int64),
            field("typ", DataType::Utf8),
        ],
        "supplier" => vec![
            field("sk", DataType::Int64),
            field("nk", DataType::Int64),
            field("sname", DataType::Utf8),
            field("bal", DataType::Int64),
        ],
        "partsupp" => vec![
            field("pk", DataType::Int64),
            field("sk", DataType::Int64),
            field("cost", DataType::Int64),
        ],
        "nation" => vec![
            field("nk", DataType::Int64),
            field("nname", DataType::Utf8),
            field("rk", DataType::Int64),
        ],
        _ => vec![field("rk", DataType::Int64), field("nm", DataType::Utf8)],
    };
    let mut fields = fields;
    fields.push(Field::new(CHANGE_COLUMN, DataType::Utf8, false));
    Arc::new(Schema::new(fields))
}

fn q02_rows(schema: SchemaRef, ints: Vec<Vec<i64>>, strs: Vec<Vec<&str>>) -> RecordBatch {
    let mut columns: Vec<Arc<dyn Array>> = Vec::new();
    let mut ints = ints.into_iter();
    let mut strs = strs.into_iter();
    for field in schema.fields() {
        if field.data_type() == &DataType::Int64 {
            columns.push(Arc::new(Int64Array::from_iter_values(ints.next().unwrap())));
        } else {
            columns.push(Arc::new(StringArray::from_iter_values(
                strs.next().unwrap(),
            )));
        }
    }
    RecordBatch::try_new(schema, columns).unwrap()
}

async fn read_q02_mv(
    runtime: &IvmRuntime,
    mv: &IvmTable,
) -> Vec<(i64, String, String, i64, String)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select bal, sname, nname, pk, mfgr from mv order by pk, sname")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let bals = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let snames = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let nnames = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let pks = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mfgrs = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                bals.value(row),
                snames.value(row).to_string(),
                nnames.value(row).to_string(),
                pks.value(row),
                mfgrs.value(row).to_string(),
            ));
        }
    }
    rows
}

/// The Q02 shape: a correlated `cost = (SELECT min(cost) ...)` decorrelates
/// to a semi join on two equalities (the key and the aggregate value).
#[test_log::test(tokio::test)]
async fn semi_join_with_min_cost_equality_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    async fn q02_table(
        runtime: &IvmRuntime,
        dir: &tempfile::TempDir,
        suffix: &str,
        table: &str,
        pks: &[&str],
    ) -> IvmTable {
        runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_q02_{table}_{suffix}"),
                    table_path(dir, &format!("q02_{table}")),
                    q02_schema(table),
                )
                .with_primary_keys(pks.iter().map(|s| s.to_string()).collect())
                .with_cdc_column(CHANGE_COLUMN),
            )
            .await
            .unwrap()
    }
    let region = q02_table(&runtime, &dir, &suffix, "region", &["rk"]).await;
    let nation = q02_table(&runtime, &dir, &suffix, "nation", &["nk"]).await;
    let supplier = q02_table(&runtime, &dir, &suffix, "supplier", &["sk"]).await;
    let part = q02_table(&runtime, &dir, &suffix, "part", &["pk"]).await;
    let partsupp = q02_table(&runtime, &dir, &suffix, "partsupp", &["pk", "sk"]).await;

    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("bal", DataType::Int64, false),
        Field::new("sname", DataType::Utf8, false),
        Field::new("nname", DataType::Utf8, false),
        Field::new("pk", DataType::Int64, false),
        Field::new("mfgr", DataType::Utf8, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q02_mv_{suffix}"),
                table_path(&dir, "q02_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["pk".to_string(), "sname".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT s.bal, s.sname, n.nname, p.pk, p.mfgr \
         FROM {} p, {} ps, {} s, {} n, {} r \
         WHERE p.pk = ps.pk AND s.sk = ps.sk AND p.size = 15 AND p.typ LIKE '%BRASS' \
           AND s.nk = n.nk AND n.rk = r.rk AND r.nm = 'EUROPE' \
           AND ps.cost = (SELECT min(ps2.cost) FROM {} ps2, {} s2, {} n2, {} r2 \
             WHERE p.pk = ps2.pk AND s2.sk = ps2.sk AND s2.nk = n2.nk AND n2.rk = r2.rk AND r2.nm = 'EUROPE')",
        mv.table_name,
        part.table_name,
        partsupp.table_name,
        supplier.table_name,
        nation.table_name,
        region.table_name,
        partsupp.table_name,
        supplier.table_name,
        nation.table_name,
        region.table_name
    );

    region
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("region"),
                vec![vec![1, 2]],
                vec![vec!["EUROPE", "AMERICA"], vec!["insert", "insert"]],
            ),
        )
        .await
        .unwrap();
    nation
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("nation"),
                vec![vec![10, 20], vec![1, 2]],
                vec![vec!["FRANCE", "BRAZIL"], vec!["insert", "insert"]],
            ),
        )
        .await
        .unwrap();
    supplier
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("supplier"),
                vec![vec![100, 200], vec![10, 20], vec![500, 900]],
                vec![vec!["SuppA", "SuppB"], vec!["insert", "insert"]],
            ),
        )
        .await
        .unwrap();
    part.append_batch(
        runtime.client(),
        q02_rows(
            q02_schema("part"),
            vec![vec![1, 2, 3], vec![15, 15, 16]],
            vec![
                vec!["M1", "M2", "M3"],
                vec!["RED BRASS", "BLUE BRASS", "RED BRASS"],
                vec!["insert", "insert", "insert"],
            ],
        ),
    )
    .await
    .unwrap();
    partsupp
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("partsupp"),
                vec![
                    vec![1, 1, 2, 2, 3],
                    vec![100, 200, 100, 200, 100],
                    vec![50, 30, 40, 10, 5],
                ],
                vec![vec!["insert"; 5]],
            ),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_q02_mv(runtime, &mv).await,
        vec![
            (
                500,
                "SuppA".to_string(),
                "FRANCE".to_string(),
                1,
                "M1".to_string()
            ),
            (
                500,
                "SuppA".to_string(),
                "FRANCE".to_string(),
                2,
                "M2".to_string()
            ),
        ]
    );

    // Part 2's Europe minimum drops to 5 (its updated row still qualifies
    // at the new minimum); a new part 4 appears with its Europe minimum at
    // cost 77.
    partsupp
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("partsupp"),
                vec![vec![2, 4], vec![100, 100], vec![5, 77]],
                vec![vec!["insert", "insert"]],
            ),
        )
        .await
        .unwrap();
    part.append_batch(
        runtime.client(),
        q02_rows(
            q02_schema("part"),
            vec![vec![4], vec![15]],
            vec![vec!["M4"], vec!["GREEN BRASS"], vec!["insert"]],
        ),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_q02_mv(runtime, &mv).await,
        vec![
            (
                500,
                "SuppA".to_string(),
                "FRANCE".to_string(),
                1,
                "M1".to_string()
            ),
            (
                500,
                "SuppA".to_string(),
                "FRANCE".to_string(),
                2,
                "M2".to_string()
            ),
            (
                500,
                "SuppA".to_string(),
                "FRANCE".to_string(),
                4,
                "M4".to_string()
            ),
        ]
    );

    // Deleting part 2's only Europe supply row removes it from the result.
    partsupp
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("partsupp"),
                vec![vec![2], vec![100], vec![5]],
                vec![vec!["delete"]],
            ),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_q02_mv(runtime, &mv).await,
        vec![
            (
                500,
                "SuppA".to_string(),
                "FRANCE".to_string(),
                1,
                "M1".to_string()
            ),
            (
                500,
                "SuppA".to_string(),
                "FRANCE".to_string(),
                4,
                "M4".to_string()
            ),
        ]
    );
}

fn q11_partsupp_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("sk", DataType::Int64, false),
        Field::new("avail", DataType::Int64, false),
        Field::new("cost", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q11_partsupp_batch(rows: &[(i64, i64, i64, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q11_partsupp_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.4))),
        ],
    )
    .unwrap()
}

fn q11_simple_schema(pairs: &[(&str, DataType)]) -> SchemaRef {
    let mut fields: Vec<Field> = pairs
        .iter()
        .map(|(name, data_type)| Field::new(*name, data_type.clone(), false))
        .collect();
    fields.push(Field::new(CHANGE_COLUMN, DataType::Utf8, false));
    Arc::new(Schema::new(fields))
}

async fn read_q11_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select pk, value from mv order by pk")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let pks = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((pks.value(row), vals.value(row)));
        }
    }
    rows
}

/// The Q11 shape: a grouped aggregate whose HAVING compares against an
/// uncorrelated scalar aggregate subquery over a join.
#[test_log::test(tokio::test)]
async fn having_aggregate_with_scalar_subquery_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let partsupp = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q11_ps_{suffix}"),
                table_path(&dir, "q11_ps"),
                q11_partsupp_schema(),
            )
            .with_primary_keys(vec!["pk".to_string(), "sk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let supplier = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q11_s_{suffix}"),
                table_path(&dir, "q11_s"),
                q11_simple_schema(&[("sk", DataType::Int64), ("nk", DataType::Int64)]),
            )
            .with_primary_keys(vec!["sk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let nation = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q11_n_{suffix}"),
                table_path(&dir, "q11_n"),
                q11_simple_schema(&[
                    ("nk", DataType::Int64),
                    ("nm", DataType::Utf8),
                    ("rk", DataType::Int64),
                ]),
            )
            .with_primary_keys(vec!["nk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("value", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q11_mv_{suffix}"),
                table_path(&dir, "q11_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["pk".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT ps.pk AS pk, SUM(ps.cost * ps.avail) AS value \
         FROM {} ps, {} s, {} n \
         WHERE s.sk = ps.sk AND s.nk = n.nk AND n.nm = 'GERMANY' \
         GROUP BY ps.pk \
         HAVING SUM(ps.cost * ps.avail) > (SELECT SUM(ps2.cost * ps2.avail) * 0.0001 \
           FROM {} ps2, {} s2, {} n2 \
           WHERE s2.sk = ps2.sk AND s2.nk = n2.nk AND n2.nm = 'GERMANY')",
        mv.table_name,
        partsupp.table_name,
        supplier.table_name,
        nation.table_name,
        partsupp.table_name,
        supplier.table_name,
        nation.table_name
    );

    nation
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("nation"),
                vec![vec![10, 20], vec![1, 1]],
                vec![vec!["GERMANY", "FRANCE"], vec!["insert", "insert"]],
            ),
        )
        .await
        .unwrap();
    supplier
        .append_batch(
            runtime.client(),
            q02_rows(
                q11_simple_schema(&[("sk", DataType::Int64), ("nk", DataType::Int64)]),
                vec![vec![100, 200], vec![10, 20]],
                vec![vec!["insert", "insert"]],
            ),
        )
        .await
        .unwrap();
    partsupp
        .append_batch(
            runtime.client(),
            q11_partsupp_batch(&[
                (1, 100, 10, 10, "insert"),
                (1, 200, 5, 10, "insert"),
                (2, 100, 10, 100, "insert"),
            ]),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_q11_mv(runtime, &mv).await, vec![(1, 100), (2, 1000)]);

    // Zeroing part 2's Germany supply drops it under the threshold (and
    // shrinks the threshold itself).
    partsupp
        .append_batch(
            runtime.client(),
            q11_partsupp_batch(&[(2, 100, 0, 100, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_q11_mv(runtime, &mv).await, vec![(1, 100)]);
}

fn q15_lineitem_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ok", DataType::Int64, false),
        Field::new("ln", DataType::Int64, false),
        Field::new("sk", DataType::Int64, false),
        Field::new("price", DataType::Int64, false),
        Field::new("disc", DataType::Int64, false),
        Field::new("ship", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q15_lineitem_batch(rows: &[(i64, i64, i64, i64, i64, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q15_lineitem_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.4))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.5))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.6))),
        ],
    )
    .unwrap()
}

async fn read_q15_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, String, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select sk, nm, total from mv order by sk")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let sks = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let nms = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let totals = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                sks.value(row),
                nms.value(row).to_string(),
                totals.value(row),
            ));
        }
    }
    rows
}

/// The Q15 shape: a WITH-view aggregate whose rows must equal the maximum
/// over that same aggregate (a scalar subquery in the view's filter).
#[test_log::test(tokio::test)]
async fn view_filtered_by_its_own_maximum_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let lineitem = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q15_l_{suffix}"),
                table_path(&dir, "q15_l"),
                q15_lineitem_schema(),
            )
            .with_primary_keys(vec!["ok".to_string(), "ln".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let supplier = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q15_s_{suffix}"),
                table_path(&dir, "q15_s"),
                q11_simple_schema(&[("sk", DataType::Int64), ("nm", DataType::Utf8)]),
            )
            .with_primary_keys(vec!["sk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("sk", DataType::Int64, false),
        Field::new("nm", DataType::Utf8, false),
        Field::new("total", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q15_mv_{suffix}"),
                table_path(&dir, "q15_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["sk".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} \
         WITH revenue AS (\
           SELECT l.sk AS supplier_no, SUM(l.price - l.disc) AS total_revenue \
           FROM {} l \
           WHERE l.ship >= 9500 AND l.ship < 9600 \
           GROUP BY l.sk) \
         SELECT s.sk, s.nm, r.total_revenue AS total \
         FROM {} s, revenue r \
         WHERE s.sk = r.supplier_no \
           AND r.total_revenue = (SELECT max(total_revenue) FROM revenue)",
        mv.table_name, lineitem.table_name, supplier.table_name
    );

    supplier
        .append_batch(
            runtime.client(),
            q02_rows(
                q11_simple_schema(&[("sk", DataType::Int64), ("nm", DataType::Utf8)]),
                vec![vec![100, 200]],
                vec![vec!["SuppA", "SuppB"], vec!["insert", "insert"]],
            ),
        )
        .await
        .unwrap();
    lineitem
        .append_batch(
            runtime.client(),
            q15_lineitem_batch(&[
                (1, 1, 100, 1000, 100, 9500, "insert"),
                (1, 2, 100, 100, 0, 9500, "insert"),
                (2, 1, 200, 500, 0, 9500, "insert"),
            ]),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_q15_mv(runtime, &mv).await,
        vec![(100, "SuppA".to_string(), 1000)]
    );

    // Supplier 200 overtakes the maximum; supplier 100 drops out.
    lineitem
        .append_batch(
            runtime.client(),
            q15_lineitem_batch(&[(2, 2, 200, 800, 0, 9500, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_q15_mv(runtime, &mv).await,
        vec![(200, "SuppB".to_string(), 1300)]
    );
}

fn q22_customer_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ck", DataType::Int64, false),
        Field::new("phone", DataType::Utf8, false),
        Field::new("bal", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q22_customer_batch(rows: &[(i64, &str, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q22_customer_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
        ],
    )
    .unwrap()
}

fn q22_orders_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ok", DataType::Int64, false),
        Field::new("ck", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q22_orders_batch(rows: &[(i64, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q22_orders_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

async fn read_q22_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(String, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select cntrycode, numcust, totacctbal from mv order by cntrycode")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let codes = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let totals = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                codes.value(row).to_string(),
                counts.value(row),
                totals.value(row),
            ));
        }
    }
    rows
}

/// The Q22 shape: an uncorrelated scalar average in a WHERE filter over the
/// same source, decorrelated as a left anti join under a grouped aggregate.
#[test_log::test(tokio::test)]
async fn aggregate_over_scalar_filtered_anti_join_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let customer = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q22_c_{suffix}"),
                table_path(&dir, "q22_c"),
                q22_customer_schema(),
            )
            .with_primary_keys(vec!["ck".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let orders = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q22_o_{suffix}"),
                table_path(&dir, "q22_o"),
                q22_orders_schema(),
            )
            .with_primary_keys(vec!["ok".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("cntrycode", DataType::Utf8, false),
        Field::new("numcust", DataType::Int64, false),
        Field::new("totacctbal", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q22_mv_{suffix}"),
                table_path(&dir, "q22_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["cntrycode".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT substr(c.phone, 1, 2) AS cntrycode, COUNT(*) AS numcust, SUM(c.bal) AS totacctbal \
         FROM {} c \
         WHERE substr(c.phone, 1, 2) IN ('13', '31') \
           AND c.bal > (SELECT avg(c2.bal) FROM {} c2 \
             WHERE c2.bal > 0 AND substr(c2.phone, 1, 2) IN ('13', '31')) \
           AND c.ck NOT IN (SELECT o.ck FROM {} o) \
         GROUP BY cntrycode",
        mv.table_name, customer.table_name, customer.table_name, orders.table_name
    );

    customer
        .append_batch(
            runtime.client(),
            q22_customer_batch(&[
                (1, "13-1", 100, "insert"),
                (2, "31-1", 300, "insert"),
                (3, "13-2", 500, "insert"),
                (4, "99-1", 10000, "insert"),
                (5, "13-3", -50, "insert"),
            ]),
        )
        .await
        .unwrap();
    orders
        .append_batch(runtime.client(), q22_orders_batch(&[(1, 5, "insert")]))
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_q22_mv(runtime, &mv).await,
        vec![("13".to_string(), 1, 500)]
    );

    // The new customer's balance raises the average and itself qualifies.
    customer
        .append_batch(
            runtime.client(),
            q22_customer_batch(&[(6, "31-9", 1000, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_q22_mv(runtime, &mv).await,
        vec![("13".to_string(), 1, 500), ("31".to_string(), 1, 1000)]
    );

    // An order for customer 3 removes it through the anti join.
    orders
        .append_batch(runtime.client(), q22_orders_batch(&[(2, 3, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_q22_mv(runtime, &mv).await,
        vec![("31".to_string(), 1, 1000)]
    );
}

fn q22r_items_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q22r_items_batch(rows: &[(i64, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q22r_items_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

async fn read_q22r_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select id, val from mv order by id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), vals.value(row)));
        }
    }
    rows
}

/// A row filter against a global scalar average: raising the average drops
/// rows without any source delta of their own, lowering it readmits them,
/// and a replace with the same value leaves the view untouched.  Exercises
/// the scalar-direction shortcut (persisted previous values) as well as the
/// full re-evaluation fallback.
#[test_log::test(tokio::test)]
async fn row_scalar_direction_re_evaluates_only_shrinking_rows() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let items = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q22r_items_{suffix}"),
                table_path(&dir, "q22r_items"),
                q22r_items_schema(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q22r_mv_{suffix}"),
                table_path(&dir, "q22r_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT id, val FROM {} \
         WHERE val > (SELECT avg(val) FROM {})",
        mv.table_name, items.table_name, items.table_name
    );

    items
        .append_batch(
            runtime.client(),
            q22r_items_batch(&[(1, 10, "insert"), (2, 20, "insert"), (3, 30, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    // avg = 20: only val 30 passes.
    assert_eq!(read_q22r_mv(runtime, &mv).await, vec![(3, 30)]);

    // Rewriting a passing-out row with its own value leaves the average
    // unchanged; the passing set is untouched.
    items
        .append_batch(runtime.client(), q22r_items_batch(&[(2, 20, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_q22r_mv(runtime, &mv).await, vec![(3, 30)]);

    // A large row raises the average to 40: row 3 drops out without a
    // source delta of its own.
    items
        .append_batch(runtime.client(), q22r_items_batch(&[(4, 100, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_q22r_mv(runtime, &mv).await, vec![(4, 100)]);

    // Small rows pull the average back down to ~20.4: row 3 readmits.
    items
        .append_batch(
            runtime.client(),
            q22r_items_batch(&[(5, 1, "insert"), (6, 1, "insert"), (7, 1, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_q22r_mv(runtime, &mv).await, vec![(3, 30), (4, 100)]);
}

/// A scalar filter whose literal text contains the subquery's SQL must bind
/// the parsed scalar node, not replace substrings in the rendered SQL.
#[test_log::test(tokio::test)]
async fn row_scalar_literal_rewrite_ignores_sql_text_literals() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = create_source(&runtime, &dir, &format!("ivm_sqlit_src_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_sqlit_dim_{suffix}")).await;
    let output_columns = vec!["k".to_string(), "v".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sqlit_mv_{suffix}"),
                table_path(&dir, "mv"),
                row_mv_schema_for(&source_schema(), &output_columns).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let literal = format!("(SELECT avg(v) FROM {})", dim.table_name);
    let statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} WHERE g <> '{literal}' AND v > (SELECT avg(v) FROM {})",
        mv.table_name, source.table_name, dim.table_name
    );
    dim.append_batch(runtime.client(), source_batch(&[(1, "d", 20, "insert")]))
        .await
        .unwrap();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, literal.as_str(), 30, "insert"), (2, "ok", 30, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_kv_rows(runtime, &mv).await, vec![(2, 30)]);
}

/// A source column renamed to a computed projection is not the bound input:
/// a shrinking scalar bound must retract through the source-key path.
#[test_log::test(tokio::test)]
async fn row_scalar_projection_alias_uses_source_lookup_on_shrink() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = create_source(&runtime, &dir, &format!("ivm_proj_src_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_proj_dim_{suffix}")).await;
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_proj_mv_{suffix}"),
                table_path(&dir, "mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, v * 2 AS v FROM {} WHERE v > (SELECT avg(v) FROM {})",
        mv.table_name, source.table_name, dim.table_name
    );
    dim.append_batch(runtime.client(), source_batch(&[(1, "d", 10, "insert")]))
        .await
        .unwrap();
    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 15, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_kv_rows(runtime, &mv).await, vec![(1, 30)]);

    // avg rises to 20: source v=15 fails, so the MV row must be retracted even
    // though the MV also has a column named v (holding 30).
    dim.append_batch(runtime.client(), source_batch(&[(2, "d", 30, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(read_kv_rows(runtime, &mv).await.is_empty());
}

/// Exact comparison of the maintained AVG threshold: a one-unit rise at
/// 1e9 must retract a row even though a relative tolerance would call it
/// unchanged.
#[test_log::test(tokio::test)]
async fn row_scalar_exact_avg_threshold_retracts_on_one_unit_rise() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let items = create_source(&runtime, &dir, &format!("ivm_exact_src_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_exact_dim_{suffix}")).await;
    let output_columns = vec!["k".to_string(), "v".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_exact_mv_{suffix}"),
                table_path(&dir, "mv"),
                row_mv_schema_for(&source_schema(), &output_columns).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} WHERE v > (SELECT avg(v) FROM {})",
        mv.table_name, items.table_name, dim.table_name
    );
    dim.append_batch(
        runtime.client(),
        source_batch(&[(1, "d", 1_000_000_000, "insert")]),
    )
    .await
    .unwrap();
    items
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 1_000_000_001, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_kv_rows(runtime, &mv).await, vec![(1, 1_000_000_001)]);

    dim.append_batch(
        runtime.client(),
        source_batch(&[(2, "d", 1_000_000_002, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(read_kv_rows(runtime, &mv).await.is_empty());
}

/// SUM over zero non-NULL inputs is SQL NULL, not zero: a filter against it
/// matches no rows until a non-NULL value enters the aggregate.
#[test_log::test(tokio::test)]
async fn row_scalar_sum_over_no_non_null_inputs_is_null() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let items = create_source(&runtime, &dir, &format!("ivm_nullsum_src_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_nullsum_dim_{suffix}")).await;
    let output_columns = vec!["k".to_string(), "v".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_nullsum_mv_{suffix}"),
                table_path(&dir, "mv"),
                row_mv_schema_for(&source_schema(), &output_columns).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} WHERE v > (SELECT sum(CAST(v AS DOUBLE)) FROM {} WHERE v > 100)",
        mv.table_name, items.table_name, dim.table_name
    );
    dim.append_batch(runtime.client(), source_batch(&[(1, "d", 50, "insert")]))
        .await
        .unwrap();
    items
        .append_batch(runtime.client(), source_batch(&[(1, "a", 10, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert!(read_kv_rows(runtime, &mv).await.is_empty());

    dim.append_batch(runtime.client(), source_batch(&[(2, "d", 200, "insert")]))
        .await
        .unwrap();
    items
        .append_batch(runtime.client(), source_batch(&[(2, "a", 300, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_kv_rows(runtime, &mv).await, vec![(2, 300)]);
}

/// A rebuilt global HAVING lookup seeds its accumulator from the rebuild
/// snapshot and advances the lookup cursor; toggling the lookup between
/// empty and non-empty keeps using the precomputed frame without registering
/// `lookup` twice.
#[test_log::test(tokio::test)]
async fn having_lookup_rebuild_advances_cursor_and_toggles_empty() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let schema = q11_simple_schema(&[
        ("id", DataType::Int64),
        ("grp", DataType::Int64),
        ("val", DataType::Int64),
    ]);
    let batch = |rows: &[(i64, i64, i64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    };
    let items = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_hcur_items_{suffix}"),
                table_path(&dir, "items"),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let lookup = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_hcur_lookup_{suffix}"),
                table_path(&dir, "lookup"),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_hcur_mv_{suffix}"),
                table_path(&dir, "mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["grp".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT grp, SUM(val) AS total FROM {} GROUP BY grp \
         HAVING SUM(val) > (SELECT SUM(val) FROM {})",
        mv.table_name, items.table_name, lookup.table_name
    );
    let read = || async {
        let context = SessionContext::new();
        context
            .register_table("mv", Arc::new(runtime.table_provider(&mv)))
            .unwrap();
        let batches = context
            .sql("select grp, total from mv order by grp")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let grps = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let totals = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                rows.push((grps.value(row), totals.value(row)));
            }
        }
        rows
    };
    lookup
        .append_batch(runtime.client(), batch(&[(1, 0, 100, "insert")]))
        .await
        .unwrap();
    items
        .append_batch(runtime.client(), batch(&[(1, 1, 150, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read().await, vec![(1, 150)]);

    // First incremental lookup change after rebuild: the historical 100 must
    // not be replayed into the accumulator (threshold 110, not 210).
    lookup
        .append_batch(runtime.client(), batch(&[(2, 0, 10, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read().await, vec![(1, 150)]);

    // Emptying the lookup yields SQL NULL: the group drops, and the refresh
    // must not fall back and re-register the already registered lookup frame.
    lookup
        .append_batch(
            runtime.client(),
            batch(&[(1, 0, 100, "delete"), (2, 0, 10, "delete")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(read().await.is_empty());

    lookup
        .append_batch(runtime.client(), batch(&[(3, 0, 100, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read().await, vec![(1, 150)]);
}

/// A fallback scalar evaluation that produces SQL NULL must persist NULL so a
/// later source-only refresh does not reuse a stale threshold.
#[test_log::test(tokio::test)]
async fn row_scalar_fallback_persists_null_threshold() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = create_source(&runtime, &dir, &format!("ivm_nullfb_src_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_nullfb_dim_{suffix}")).await;
    let output_columns = vec!["k".to_string(), "v".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_nullfb_mv_{suffix}"),
                table_path(&dir, "mv"),
                row_mv_schema_for(&source_schema(), &output_columns).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} WHERE v > (SELECT MAX(v) FROM {})",
        mv.table_name, source.table_name, dim.table_name
    );
    dim.append_batch(runtime.client(), source_batch(&[(1, "d", 5, "insert")]))
        .await
        .unwrap();
    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 15, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_kv_rows(runtime, &mv).await, vec![(1, 15)]);

    dim.append_batch(runtime.client(), source_batch(&[(1, "d", 10, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_kv_rows(runtime, &mv).await, vec![(1, 15)]);

    // Delete the last dim row: MAX becomes NULL and the MV empties.
    dim.append_batch(runtime.client(), source_batch(&[(1, "d", 10, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(read_kv_rows(runtime, &mv).await.is_empty());

    // Source-only refresh must compare against persisted NULL, not stale 10.
    source
        .append_batch(runtime.client(), source_batch(&[(2, "a", 25, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(read_kv_rows(runtime, &mv).await.is_empty());
}

/// BIGINT scalar thresholds must not round-trip through DOUBLE: distinct
/// values above 2^53 must compare and bind exactly.
#[test_log::test(tokio::test)]
async fn row_scalar_bigint_thresholds_are_exact() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();

    // Case 1: threshold change from 2^53 to 2^53+1 must retract the equal row.
    let source = create_source(&runtime, &dir, &format!("ivm_bigmax_src_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_bigmax_dim_{suffix}")).await;
    let output_columns = vec!["k".to_string(), "v".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_bigmax_mv_{suffix}"),
                table_path(&dir, "mv_max"),
                row_mv_schema_for(&source_schema(), &output_columns).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let max_statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} WHERE v > (SELECT MAX(v) FROM {})",
        mv.table_name, source.table_name, dim.table_name
    );
    dim.append_batch(
        runtime.client(),
        source_batch(&[(1, "d", 9_007_199_254_740_992, "insert")]),
    )
    .await
    .unwrap();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 9_007_199_254_740_993, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&max_statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_kv_rows(runtime, &mv).await,
        vec![(1, 9_007_199_254_740_993)]
    );
    dim.append_batch(
        runtime.client(),
        source_batch(&[(1, "d", 9_007_199_254_740_993, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&max_statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(read_kv_rows(runtime, &mv).await.is_empty());

    // Case 2: a source-only insert equal to a SUM threshold above 2^53 is
    // rejected because the cached threshold stays exact.
    let source2 =
        create_source(&runtime, &dir, &format!("ivm_bigsum_src_{suffix}")).await;
    let dim2 = create_source(&runtime, &dir, &format!("ivm_bigsum_dim_{suffix}")).await;
    let mv2 = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_bigsum_mv_{suffix}"),
                table_path(&dir, "mv_sum"),
                row_mv_schema_for(&source_schema(), &output_columns).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let sum_statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} WHERE v > (SELECT SUM(v) FROM {})",
        mv2.table_name, source2.table_name, dim2.table_name
    );
    dim2.append_batch(runtime.client(), source_batch(&[(1, "d", 1, "insert")]))
        .await
        .unwrap();
    source2
        .append_batch(runtime.client(), source_batch(&[(1, "a", 1, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&sum_statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert!(read_kv_rows(runtime, &mv2).await.is_empty());

    dim2.append_batch(
        runtime.client(),
        source_batch(&[(1, "d", 9_007_199_254_740_993, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&sum_statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    source2
        .append_batch(
            runtime.client(),
            source_batch(&[(2, "a", 9_007_199_254_740_993, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&sum_statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(read_kv_rows(runtime, &mv2).await.is_empty());
}

/// DECIMAL AVG must not round-trip through a DOUBLE accumulator: values
/// above 2^53 must compare exactly on bootstrap and incremental refresh.
#[test_log::test(tokio::test)]
async fn row_scalar_decimal_avg_is_exact() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = create_source(&runtime, &dir, &format!("ivm_decavg_src_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_decavg_dim_{suffix}")).await;
    let output_columns = vec!["k".to_string(), "v".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_decavg_mv_{suffix}"),
                table_path(&dir, "mv"),
                row_mv_schema_for(&source_schema(), &output_columns).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} \
         WHERE CAST(v AS DECIMAL(24,4)) > \
           (SELECT AVG(CAST(v AS DECIMAL(20,0))) FROM {})",
        mv.table_name, source.table_name, dim.table_name
    );
    dim.append_batch(
        runtime.client(),
        source_batch(&[(1, "d", 9_007_199_254_740_993, "insert")]),
    )
    .await
    .unwrap();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 9_007_199_254_740_993, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert!(read_kv_rows(runtime, &mv).await.is_empty());

    // Lowering the decimal average below the source value admits the row.
    dim.append_batch(
        runtime.client(),
        source_batch(&[(1, "d", 9_007_199_254_740_992, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_kv_rows(runtime, &mv).await,
        vec![(1, 9_007_199_254_740_993)]
    );

    // Raising it back to the equal value must retract the row again.
    dim.append_batch(
        runtime.client(),
        source_batch(&[(1, "d", 9_007_199_254_740_993, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(read_kv_rows(runtime, &mv).await.is_empty());
}

/// A text scalar threshold containing an apostrophe must be escaped when
/// persisted into the scalar-value state table.
#[test_log::test(tokio::test)]
async fn row_scalar_text_threshold_with_apostrophe() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source =
        create_source(&runtime, &dir, &format!("ivm_textthr_src_{suffix}")).await;
    let dim = create_source(&runtime, &dir, &format!("ivm_textthr_dim_{suffix}")).await;
    let output_columns = vec!["k".to_string(), "v".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_textthr_mv_{suffix}"),
                table_path(&dir, "mv"),
                row_mv_schema_for(&source_schema(), &output_columns).unwrap(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT k, v FROM {} WHERE g > (SELECT MAX(g) FROM {})",
        mv.table_name, source.table_name, dim.table_name
    );
    dim.append_batch(runtime.client(), source_batch(&[(1, "Adams", 0, "insert")]))
        .await
        .unwrap();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "Miller", 10, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_kv_rows(runtime, &mv).await, vec![(1, 10)]);

    // O'Brien sorts after Miller; the apostrophe must not break state SQL.
    dim.append_batch(
        runtime.client(),
        source_batch(&[(1, "O'Brien", 0, "insert")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(read_kv_rows(runtime, &mv).await.is_empty());

    // Baker sorts before Miller: the row is admitted again.
    dim.append_batch(runtime.client(), source_batch(&[(1, "Baker", 0, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_kv_rows(runtime, &mv).await, vec![(1, 10)]);
}

fn q11h_items_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("grp", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q11h_items_batch(rows: &[(i64, i64, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q11h_items_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
        ],
    )
    .unwrap()
}

async fn read_q11h_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select grp, total from mv order by grp")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let grps = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let totals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((grps.value(row), totals.value(row)));
        }
    }
    rows
}

/// The Q11 shape over a keyed source: a grouped sum filtered by a global
/// scalar aggregate over the same source.  Raising the global total must
/// drop groups that fall below the new threshold even though they have no
/// source delta of their own.
#[test_log::test(tokio::test)]
async fn having_global_threshold_drops_unaffected_groups() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let items = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q11h_items_{suffix}"),
                table_path(&dir, "q11h_items"),
                q11h_items_schema(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q11h_mv_{suffix}"),
                table_path(&dir, "q11h_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["grp".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} \
         SELECT grp, sum(val) AS total FROM {} \
         GROUP BY grp \
         HAVING sum(val) * 10 > (SELECT sum(val) FROM {})",
        mv.table_name, items.table_name, items.table_name
    );

    items
        .append_batch(
            runtime.client(),
            q11h_items_batch(&[
                (1, 1, 60, "insert"),
                (2, 2, 30, "insert"),
                (3, 3, 10, "insert"),
            ]),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    // total = 100: grp1 (600 > 100) and grp2 (300 > 100) pass, grp3 does not.
    assert_eq!(read_q11h_mv(runtime, &mv).await, vec![(1, 60), (2, 30)]);

    // grp2 grows to 600, total to 670: grp1 (600 > 670 false) drops out
    // without any delta of its own.
    items
        .append_batch(runtime.client(), q11h_items_batch(&[(4, 2, 570, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_q11h_mv(runtime, &mv).await, vec![(2, 600)]);
}

fn q20s_sup_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("nref", DataType::Int64, false),
        Field::new("nm", DataType::Utf8, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q20s_sup_batch(rows: &[(i64, i64, &str, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q20s_sup_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
        ],
    )
    .unwrap()
}

fn q20s_nat_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("nid", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn q20s_nat_batch(rows: &[(i64, &str, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        q20s_nat_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

async fn read_q20s_mv(runtime: &IvmRuntime, mv: &IvmTable) -> Vec<(i64, String)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select id, nm from mv order by id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let nms = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row), nms.value(row).to_string()));
        }
    }
    rows
}

/// A single-sided inner join (only left columns selected) compiles to a
/// membership semi join.  With differently named keys (`nref` vs `nid`) the
/// spec must keep the right key names; dropping them made the runtime
/// validate `nref` against the right schema and fail.
#[test_log::test(tokio::test)]
async fn membership_join_with_differently_named_keys_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let sup = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q20s_sup_{suffix}"),
                table_path(&dir, "q20s_sup"),
                q20s_sup_schema(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let nat = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q20s_nat_{suffix}"),
                table_path(&dir, "q20s_nat"),
                q20s_nat_schema(),
            )
            .with_primary_keys(vec!["nid".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("nm", DataType::Utf8, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q20s_mv_{suffix}"),
                table_path(&dir, "q20s_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT id, nm FROM {} , {} \
         WHERE nref = nid AND label = 'CANADA'",
        mv.table_name, sup.table_name, nat.table_name
    );

    sup.append_batch(
        runtime.client(),
        q20s_sup_batch(&[
            (1, 10, "A", "insert"),
            (2, 20, "B", "insert"),
            (3, 10, "C", "insert"),
        ]),
    )
    .await
    .unwrap();
    nat.append_batch(
        runtime.client(),
        q20s_nat_batch(&[(10, "CANADA", "insert"), (20, "FRANCE", "insert")]),
    )
    .await
    .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_q20s_mv(runtime, &mv).await,
        vec![(1, "A".to_string()), (3, "C".to_string())]
    );

    nat.append_batch(
        runtime.client(),
        q20s_nat_batch(&[(30, "CANADA", "insert")]),
    )
    .await
    .unwrap();
    sup.append_batch(runtime.client(), q20s_sup_batch(&[(4, 30, "D", "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_q20s_mv(runtime, &mv).await,
        vec![
            (1, "A".to_string()),
            (3, "C".to_string()),
            (4, "D".to_string())
        ]
    );
}

fn q02_decimal_batch(rows: &[(i64, i64, i128, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Int64, false),
            Field::new("sk", DataType::Int64, false),
            Field::new("cost", DataType::Decimal128(15, 2), false),
            Field::new(CHANGE_COLUMN, DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(
                Decimal128Array::from_iter_values(rows.iter().map(|r| r.2))
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
            ),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
        ],
    )
    .unwrap()
}

/// Two Europe nations supply the same part: the minimum must be taken over
/// both, and a cost update must move the qualifying row.
#[test_log::test(tokio::test)]
async fn semi_join_min_cost_across_two_europe_nations_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    async fn q02_table(
        runtime: &IvmRuntime,
        dir: &tempfile::TempDir,
        suffix: &str,
        table: &str,
        pks: &[&str],
    ) -> IvmTable {
        runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_q02b_{table}_{suffix}"),
                    table_path(dir, &format!("q02b_{table}")),
                    q02_schema(table),
                )
                .with_primary_keys(pks.iter().map(|s| s.to_string()).collect())
                .with_cdc_column(CHANGE_COLUMN),
            )
            .await
            .unwrap()
    }
    let region = q02_table(&runtime, &dir, &suffix, "region", &["rk"]).await;
    let nation = q02_table(&runtime, &dir, &suffix, "nation", &["nk"]).await;
    let supplier = q02_table(&runtime, &dir, &suffix, "supplier", &["sk"]).await;
    let part = q02_table(&runtime, &dir, &suffix, "part", &["pk"]).await;
    let partsupp = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q02b_ps_{suffix}"),
                table_path(&dir, "q02b_ps"),
                Arc::new(Schema::new(vec![
                    Field::new("pk", DataType::Int64, false),
                    Field::new("sk", DataType::Int64, false),
                    Field::new("cost", DataType::Decimal128(15, 2), false),
                    Field::new(CHANGE_COLUMN, DataType::Utf8, false),
                ])),
            )
            .with_primary_keys(vec!["pk".to_string(), "sk".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("bal", DataType::Int64, false),
        Field::new("sname", DataType::Utf8, false),
        Field::new("nname", DataType::Utf8, false),
        Field::new("pk", DataType::Int64, false),
        Field::new("mfgr", DataType::Utf8, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q02b_mv_{suffix}"),
                table_path(&dir, "q02b_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["pk".to_string(), "sname".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT s.bal, s.sname, n.nname, p.pk, p.mfgr \
         FROM {} p, {} ps, {} s, {} n, {} r \
         WHERE p.pk = ps.pk AND s.sk = ps.sk AND p.size = 15 AND p.typ LIKE '%BRASS' \
           AND s.nk = n.nk AND n.rk = r.rk AND r.nm = 'EUROPE' \
           AND ps.cost = (SELECT min(ps2.cost) FROM {} ps2, {} s2, {} n2, {} r2 \
             WHERE p.pk = ps2.pk AND s2.sk = ps2.sk AND s2.nk = n2.nk AND n2.rk = r2.rk AND r2.nm = 'EUROPE')",
        mv.table_name,
        part.table_name,
        partsupp.table_name,
        supplier.table_name,
        nation.table_name,
        region.table_name,
        partsupp.table_name,
        supplier.table_name,
        nation.table_name,
        region.table_name
    );

    region
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("region"),
                vec![vec![1, 2]],
                vec![vec!["EUROPE", "AMERICA"], vec!["insert", "insert"]],
            ),
        )
        .await
        .unwrap();
    nation
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("nation"),
                vec![vec![10, 20, 30], vec![1, 2, 1]],
                vec![
                    vec!["FRANCE", "BRAZIL", "RUSSIA"],
                    vec!["insert", "insert", "insert"],
                ],
            ),
        )
        .await
        .unwrap();
    supplier
        .append_batch(
            runtime.client(),
            q02_rows(
                q02_schema("supplier"),
                vec![vec![100, 200, 300], vec![10, 20, 30], vec![500, 900, 700]],
                vec![
                    vec!["SuppA", "SuppB", "SuppC"],
                    vec!["insert", "insert", "insert"],
                ],
            ),
        )
        .await
        .unwrap();
    part.append_batch(
        runtime.client(),
        q02_rows(
            q02_schema("part"),
            vec![vec![1, 2], vec![15, 15]],
            vec![
                vec!["M1", "M2"],
                vec!["RED BRASS", "BLUE BRASS"],
                vec!["insert", "insert"],
            ],
        ),
    )
    .await
    .unwrap();
    partsupp
        .append_batch(
            runtime.client(),
            q02_decimal_batch(&[
                (1, 100, 5000, "insert"),
                (1, 200, 1000, "insert"),
                (1, 300, 4500, "insert"),
                (2, 100, 4000, "insert"),
                (2, 200, 500, "insert"),
                (2, 300, 3500, "insert"),
            ]),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_q02_mv(runtime, &mv).await,
        vec![
            (
                700,
                "SuppC".to_string(),
                "RUSSIA".to_string(),
                1,
                "M1".to_string()
            ),
            (
                700,
                "SuppC".to_string(),
                "RUSSIA".to_string(),
                2,
                "M2".to_string()
            ),
        ]
    );

    // Part 1's Russia cost rises above the France cost; part 2 loses its
    // Russia supply row entirely.  Both qualifying rows switch to SuppA.
    partsupp
        .append_batch(
            runtime.client(),
            q02_decimal_batch(&[(1, 300, 6000, "insert"), (2, 300, 3500, "delete")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_q02_mv(runtime, &mv).await,
        vec![
            (
                500,
                "SuppA".to_string(),
                "FRANCE".to_string(),
                1,
                "M1".to_string()
            ),
            (
                500,
                "SuppA".to_string(),
                "FRANCE".to_string(),
                2,
                "M2".to_string()
            ),
        ]
    );
}

fn q02c_schema(table: &str) -> SchemaRef {
    let dec = DataType::Decimal128(15, 2);
    let i64t = DataType::Int64;
    let txt = DataType::Utf8;
    let fields = match table {
        "part" => vec![
            Field::new("p_partkey", i64t.clone(), false),
            Field::new("p_mfgr", txt.clone(), false),
            Field::new("p_size", DataType::Int32, false),
            Field::new("p_type", txt.clone(), false),
        ],
        "supplier" => vec![
            Field::new("s_suppkey", i64t.clone(), false),
            Field::new("s_name", txt.clone(), false),
            Field::new("s_address", txt.clone(), false),
            Field::new("s_nationkey", i64t.clone(), false),
            Field::new("s_phone", txt.clone(), false),
            Field::new("s_acctbal", dec.clone(), false),
            Field::new("s_comment", txt.clone(), false),
        ],
        "partsupp" => vec![
            Field::new("ps_partkey", i64t.clone(), false),
            Field::new("ps_suppkey", i64t.clone(), false),
            Field::new("ps_supplycost", dec.clone(), false),
        ],
        "nation" => vec![
            Field::new("n_nationkey", i64t.clone(), false),
            Field::new("n_name", txt.clone(), false),
            Field::new("n_regionkey", i64t.clone(), false),
        ],
        _ => vec![
            Field::new("r_regionkey", i64t.clone(), false),
            Field::new("r_name", txt.clone(), false),
        ],
    };
    let mut fields = fields;
    fields.push(Field::new(CHANGE_COLUMN, DataType::Utf8, false));
    Arc::new(Schema::new(fields))
}

fn q02c_batch(
    table: &str,
    ints: Vec<Vec<i64>>,
    strs: Vec<Vec<&str>>,
    decs: Vec<Vec<i128>>,
) -> RecordBatch {
    let schema = q02c_schema(table);
    let mut columns: Vec<Arc<dyn Array>> = Vec::new();
    let mut ints = ints.into_iter();
    let mut strs = strs.into_iter();
    let mut decs = decs.into_iter();
    for field in schema.fields() {
        match field.data_type() {
            DataType::Int64 => {
                columns.push(Arc::new(Int64Array::from_iter_values(ints.next().unwrap())))
            }
            DataType::Int32 => {
                columns.push(Arc::new(arrow_array::Int32Array::from_iter_values(
                    ints.next()
                        .unwrap()
                        .into_iter()
                        .map(|v| v as i32)
                        .collect::<Vec<_>>(),
                )))
            }
            DataType::Decimal128(15, 2) => columns.push(Arc::new(
                Decimal128Array::from_iter_values(decs.next().unwrap())
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
            )),
            _ => columns.push(Arc::new(StringArray::from_iter_values(
                strs.next().unwrap(),
            ))),
        }
    }
    RecordBatch::try_new(schema, columns).unwrap()
}

/// The bench Q02 shape verbatim: real column names (differently named join
/// keys), decimal costs, two hash buckets, four suppliers per part.
#[test_log::test(tokio::test)]
async fn semi_join_min_cost_bench_shape_is_maintained() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    async fn q02c_table(
        runtime: &IvmRuntime,
        dir: &tempfile::TempDir,
        suffix: &str,
        table: &str,
        pks: &[&str],
    ) -> IvmTable {
        let mut options = IvmTableOptions::new(
            format!("ivm_q02c_{table}_{suffix}"),
            table_path(dir, &format!("q02c_{table}")),
            q02c_schema(table),
        )
        .with_primary_keys(pks.iter().map(|s| s.to_string()).collect())
        .with_cdc_column(CHANGE_COLUMN);
        options.hash_bucket_num = "2".to_string();
        runtime.create_table(options).await.unwrap()
    }
    let region = q02c_table(&runtime, &dir, &suffix, "region", &["r_regionkey"]).await;
    let nation = q02c_table(&runtime, &dir, &suffix, "nation", &["n_nationkey"]).await;
    let supplier = q02c_table(&runtime, &dir, &suffix, "supplier", &["s_suppkey"]).await;
    let part = q02c_table(&runtime, &dir, &suffix, "part", &["p_partkey"]).await;
    let partsupp = q02c_table(
        &runtime,
        &dir,
        &suffix,
        "partsupp",
        &["ps_partkey", "ps_suppkey"],
    )
    .await;
    let mv_schema = Arc::new(Schema::new(vec![
        Field::new("s_acctbal", DataType::Decimal128(15, 2), false),
        Field::new("s_name", DataType::Utf8, false),
        Field::new("n_name", DataType::Utf8, false),
        Field::new("p_partkey", DataType::Int64, false),
        Field::new("p_mfgr", DataType::Utf8, false),
        Field::new("s_address", DataType::Utf8, false),
        Field::new("s_phone", DataType::Utf8, false),
        Field::new("s_comment", DataType::Utf8, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_q02c_mv_{suffix}"),
                table_path(&dir, "q02c_mv"),
                mv_schema,
            )
            .with_primary_keys(vec!["p_partkey".to_string(), "s_name".to_string()])
            .with_allow_fallback(false),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let statement = format!(
        "INSERT INTO {} SELECT s.s_acctbal, s.s_name, n.n_name, p.p_partkey, p.p_mfgr, s.s_address, s.s_phone, s.s_comment \
         FROM {} p, {} ps, {} s, {} n, {} r \
         WHERE p.p_partkey = ps.ps_partkey AND s.s_suppkey = ps.ps_suppkey AND p.p_size = 15 AND p.p_type LIKE '%BRASS' \
           AND s.s_nationkey = n.n_nationkey AND n.n_regionkey = r.r_regionkey AND r.r_name = 'EUROPE' \
           AND ps.ps_supplycost = (SELECT min(ps2.ps_supplycost) FROM {} ps2, {} s2, {} n2, {} r2 \
             WHERE p.p_partkey = ps2.ps_partkey AND s2.s_suppkey = ps2.ps_suppkey AND s2.s_nationkey = n2.n_nationkey AND n2.n_regionkey = r2.r_regionkey AND r2.r_name = 'EUROPE')",
        mv.table_name,
        part.table_name,
        partsupp.table_name,
        supplier.table_name,
        nation.table_name,
        region.table_name,
        partsupp.table_name,
        supplier.table_name,
        nation.table_name,
        region.table_name
    );

    region
        .append_batch(
            runtime.client(),
            q02c_batch(
                "region",
                vec![vec![3, 1]],
                vec![vec!["EUROPE", "AMERICA"], vec!["insert", "insert"]],
                vec![],
            ),
        )
        .await
        .unwrap();
    nation
        .append_batch(
            runtime.client(),
            q02c_batch(
                "nation",
                vec![vec![10, 20, 30, 40], vec![3, 1, 3, 3]],
                vec![
                    vec!["FRANCE", "BRAZIL", "RUSSIA", "UNITED KINGDOM"],
                    vec!["insert", "insert", "insert", "insert"],
                ],
                vec![],
            ),
        )
        .await
        .unwrap();
    supplier
        .append_batch(
            runtime.client(),
            q02c_batch(
                "supplier",
                vec![vec![100, 200, 300, 7], vec![10, 20, 30, 40]],
                vec![
                    vec!["SuppA", "SuppB", "SuppC", "SuppD"],
                    vec!["addrA", "addrB", "addrC", "addrD"],
                    vec!["phoneA", "phoneB", "phoneC", "phoneD"],
                    vec!["commentA", "commentB", "commentC", "commentD"],
                    vec!["insert", "insert", "insert", "insert"],
                ],
                vec![vec![50000, 90000, 70000, 682035]],
            ),
        )
        .await
        .unwrap();
    part.append_batch(
        runtime.client(),
        q02c_batch(
            "part",
            vec![vec![323], vec![15]],
            vec![vec!["Manufacturer#4"], vec!["RED BRASS"], vec!["insert"]],
            vec![],
        ),
    )
    .await
    .unwrap();
    // France(A) 50.00, Brazil(B) 10.00, Russia(C) 45.00, UK(D) 40.00:
    // the Europe minimum is SuppD (UK) at 40.00.
    partsupp
        .append_batch(
            runtime.client(),
            q02c_batch(
                "partsupp",
                vec![vec![323, 323, 323, 323], vec![100, 200, 300, 7]],
                vec![vec!["insert", "insert", "insert", "insert"]],
                vec![vec![5000, 1000, 4500, 4000]],
            ),
        )
        .await
        .unwrap();

    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(&mv)))
        .unwrap();
    let batches = context
        .sql("select s_acctbal, s_name, n_name, p_partkey, p_mfgr from mv order by p_partkey")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let bals = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let snames = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let nnames = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let pks = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mfgrs = batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                bals.value(row),
                snames.value(row).to_string(),
                nnames.value(row).to_string(),
                pks.value(row),
                mfgrs.value(row).to_string(),
            ));
        }
    }
    assert_eq!(
        rows,
        vec![(
            682035,
            "SuppD".to_string(),
            "UNITED KINGDOM".to_string(),
            323,
            "Manufacturer#4".to_string()
        )]
    );
}
