// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Target projection sinks: a user target table whose schema/primary key is
//! independent of the maintenance state.

use std::sync::Arc;

use arrow_array::{
    Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::SessionContext;
use lakesoul_ivm::{
    IVM_EPOCH_COLUMN, IVM_ROW_KINDS_COLUMN, IvmRuntime, IvmSqlExecutor, IvmTable,
    IvmTableOptions, StateRole, ViewSpec,
};
use tempfile::tempdir;

const CHANGE: &str = "op";

fn table_path(dir: &tempfile::TempDir, name: &str) -> String {
    format!("file://{}", dir.path().join(name).display())
}

fn source_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
        Field::new(CHANGE, DataType::Utf8, false),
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

async fn source(runtime: &IvmRuntime, dir: &tempfile::TempDir, tag: &str) -> IvmTable {
    runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sink_{tag}"),
                table_path(dir, tag),
                source_schema(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE),
        )
        .await
        .unwrap()
}

/// A target partition move must keep the old partition's delete.  The state
/// row is unpartitioned; the sink, not the state, knows the target partition.
#[test_log::test(tokio::test)]
async fn target_partition_move_removes_the_old_partition_row() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("mv_src_{suffix}")).await;
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("biz_key", DataType::Utf8, false),
        Field::new("stat_date", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_move_target_{suffix}"),
                table_path(&dir, "target"),
                target_schema,
            )
            .with_primary_keys(vec!["biz_key".to_string()])
            .with_range_partition_columns(vec!["stat_date".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT CAST(k AS VARCHAR) AS biz_key, g AS stat_date, v FROM {}",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[
                (1, "2026-08-01", 10, "insert"),
                (2, "2026-08-01", 20, "insert"),
            ]),
        )
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();

    // The same business key moves to another target partition.
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "2026-08-02", 11, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");

    let context = SessionContext::new();
    context
        .register_table("target", Arc::new(runtime.table_provider(&target)))
        .unwrap();
    let batches = context
        .sql("select biz_key, stat_date, v from target order by biz_key, stat_date")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let dates = batch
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
                keys.value(row).to_string(),
                dates.value(row).to_string(),
                values.value(row),
            ));
        }
    }
    assert_eq!(
        rows,
        vec![
            ("1".to_string(), "2026-08-02".to_string(), 11),
            ("2".to_string(), "2026-08-01".to_string(), 20),
        ]
    );
}

#[test_log::test(tokio::test)]
async fn target_key_and_schema_are_independent_of_the_state() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("src_{suffix}")).await;
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("biz_key", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("count_v", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sink_mv_{suffix}"),
                table_path(&dir, "mv"),
                target_schema,
            )
            .with_primary_keys(vec!["biz_key".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT CAST(k AS VARCHAR) || ':' || g AS biz_key, \
         SUM(v) AS sum_v, COUNT(*) AS count_v FROM {} GROUP BY k, g",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 10, "insert"), (2, "b", 20, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_target(runtime, &target).await,
        vec![("1:a".to_string(), 10, 1), ("2:b".to_string(), 20, 1)]
    );

    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 12, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_target(runtime, &target).await,
        vec![("1:a".to_string(), 12, 1), ("2:b".to_string(), 20, 1)]
    );

    // Moving the group changes the target business key: the old target row
    // is retracted and the new one inserted.
    source
        .append_batch(runtime.client(), source_batch(&[(1, "c", 13, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_target(runtime, &target).await,
        vec![("1:c".to_string(), 13, 1), ("2:b".to_string(), 20, 1)]
    );

    source
        .append_batch(runtime.client(), source_batch(&[(2, "b", 20, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_target(runtime, &target).await,
        vec![("1:c".to_string(), 13, 1)]
    );

    // A changed maintenance definition rebuilds the state and the target.
    let changed = format!(
        "INSERT INTO {} SELECT CAST(k AS VARCHAR) || ':' || g AS biz_key, \
         SUM(v) AS sum_v, COUNT(*) AS count_v FROM {} WHERE v > 0 GROUP BY k, g",
        target.table_name, source.table_name
    );
    let execution = executor.execute(&changed).await.unwrap();
    assert_eq!(execution.action.label(), "rebuild");
    assert_eq!(
        read_target(executor.runtime(), &target).await,
        vec![("1:c".to_string(), 13, 1)]
    );

    // Rebuilding the maintenance state out of band resets its changelog; the
    // next statement must rebuild the target instead of consuming the
    // insert-only snapshot as a delta.
    let state_table = runtime
        .open_table(
            &format!("{}__ivm_state", target.table_name),
            &target.namespace,
        )
        .await
        .unwrap();
    let state_spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&state_table.table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    runtime.rebuild_spec(&state_spec).await.unwrap();
    let execution = executor.execute(&changed).await.unwrap();
    assert_eq!(execution.action.label(), "rebuild");
    assert_eq!(
        read_target(executor.runtime(), &target).await,
        vec![("1:c".to_string(), 13, 1)]
    );
}

fn join_left_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("lk", DataType::Utf8, false),
        Field::new("jk", DataType::Utf8, true),
        Field::new("lv", DataType::Utf8, true),
        Field::new(CHANGE, DataType::Utf8, false),
    ]))
}

fn join_right_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("jk", DataType::Utf8, false),
        Field::new("rv", DataType::Int64, true),
        Field::new(CHANGE, DataType::Utf8, false),
    ]))
}

fn join_left_batch(rows: &[(&str, &str, &str, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        join_left_schema(),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap()
}

fn join_right_batch(rows: &[(&str, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        join_right_schema(),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
        ],
    )
    .unwrap()
}

#[test_log::test(tokio::test)]
async fn a_computed_final_row_folds_into_the_sink() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let left = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_fold_left_{suffix}"),
                table_path(&dir, "left"),
                join_left_schema(),
            )
            .with_primary_keys(vec!["lk".to_string()])
            .with_cdc_column(CHANGE),
        )
        .await
        .unwrap();
    let right = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_fold_right_{suffix}"),
                table_path(&dir, "right"),
                join_right_schema(),
            )
            .with_primary_keys(vec!["jk".to_string()])
            .with_cdc_column(CHANGE),
        )
        .await
        .unwrap();
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("score", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sink_fold_{suffix}"),
                table_path(&dir, "fold"),
                target_schema,
            )
            .with_primary_keys(vec!["score".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT \
         CASE WHEN r.rv IS NULL THEN 0 ELSE r.rv END + LENGTH(l.lv) AS score, \
         l.lv AS label FROM {} l LEFT JOIN {} r ON l.jk = r.jk",
        target.table_name, left.table_name, right.table_name
    );
    let runtime = executor.runtime();
    left.append_batch(
        runtime.client(),
        join_left_batch(&[("l1", "a", "la", "insert"), ("l2", "b", "lb", "insert")]),
    )
    .await
    .unwrap();
    right
        .append_batch(
            runtime.client(),
            join_right_batch(&[("a", 10, "insert"), ("b", 20, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_score_label(runtime, &target).await,
        vec![(12, "la".to_string()), (22, "lb".to_string())]
    );

    // The final row only computed target columns; it is folded into the sink
    // instead of materializing a copy of the target.
    assert!(
        runtime
            .open_table(
                &format!("{}__ivm_state", target.table_name),
                &target.namespace
            )
            .await
            .is_err()
    );
    let states = runtime.list_states(&target.table_id).await.unwrap();
    assert!(
        states.iter().all(|state| state.role == StateRole::Mv),
        "{states:?}"
    );
    let sink: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&target.table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let ViewSpec::Sink {
        source_table_id,
        columns,
        ..
    } = sink
    else {
        panic!("expected a sink");
    };
    assert!(columns.iter().any(|column| column.expression.is_some()));
    let source_spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&source_table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(source_spec.kind(), "lookup_join");

    // A right-side update recomputes the expression and moves the target key.
    right
        .append_batch(runtime.client(), join_right_batch(&[("a", 30, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_score_label(runtime, &target).await,
        vec![(22, "lb".to_string()), (32, "la".to_string())]
    );

    // Deleting a left row removes its target row.
    left.append_batch(
        runtime.client(),
        join_left_batch(&[("l2", "b", "lb", "delete")]),
    )
    .await
    .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_score_label(runtime, &target).await,
        vec![(32, "la".to_string())]
    );

    // A rebuild of the folded source resets its changelog; the sink rebuilds
    // from the source snapshot instead of consuming it as a delta.
    let source_spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&source_table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    runtime.rebuild_spec(&source_spec).await.unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "rebuild");
    assert_eq!(
        read_score_label(executor.runtime(), &target).await,
        vec![(32, "la".to_string())]
    );
}

async fn read_score_label(runtime: &IvmRuntime, target: &IvmTable) -> Vec<(i64, String)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select score, label from mv order by score")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let scores = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let keys = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((scores.value(row), keys.value(row).to_string()));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn a_large_upsert_batch_keeps_every_target_row() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("big_src_{suffix}")).await;
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("biz_key", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("count_v", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sink_big_mv_{suffix}"),
                table_path(&dir, "mv"),
                target_schema,
            )
            .with_primary_keys(vec!["biz_key".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT CAST(k AS VARCHAR) AS biz_key, \
         SUM(v) AS sum_v, COUNT(*) AS count_v FROM {} GROUP BY k",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    let rows = (0..9_000)
        .map(|id| (id, "a", 1, "insert"))
        .collect::<Vec<_>>();
    source
        .append_batch(runtime.client(), source_batch(&rows))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(read_target(runtime, &target).await.len(), 9_000);

    let updates = (0..9_000)
        .map(|id| (id, "a", 2, "insert"))
        .collect::<Vec<_>>();
    source
        .append_batch(runtime.client(), source_batch(&updates))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    let rows = read_target(runtime, &target).await;
    assert_eq!(rows.len(), 9_000);
    assert!(rows.iter().all(|(_, sum, count)| *sum == 2 && *count == 1));
}

async fn read_target(runtime: &IvmRuntime, target: &IvmTable) -> Vec<(String, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select biz_key, sum_v, count_v from mv order by biz_key")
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
                keys.value(row).to_string(),
                sums.value(row),
                counts.value(row),
            ));
        }
    }
    rows
}

async fn read_sum_label(
    runtime: &IvmRuntime,
    target: &IvmTable,
) -> Vec<(String, i64, String)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select biz_key, sum_v, label from mv order by biz_key")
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
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let labels = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                keys.value(row).to_string(),
                sums.value(row),
                labels.value(row).to_string(),
            ));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn sum_and_scalar_use_the_mv_as_state() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("mvstate_src_{suffix}")).await;
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("biz_key", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("label", DataType::Utf8, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mvstate_target_{suffix}"),
                table_path(&dir, "target"),
                target_schema,
            )
            .with_primary_keys(vec!["biz_key".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT CAST(k AS VARCHAR) || ':' || g AS biz_key, \
         SUM(v) AS sum_v, UPPER(g) AS label FROM {} GROUP BY k, g",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 10, "insert"), (2, "b", 20, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_sum_label(runtime, &target).await,
        vec![
            ("1:a".to_string(), 10, "A".to_string()),
            ("2:b".to_string(), 20, "B".to_string()),
        ]
    );

    // The derived aggregate step uses its MV as the state: it carries the
    // hidden row count and has no separate multi-agg state tables.
    let sink: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&target.table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let ViewSpec::Sink {
        source_table_id, ..
    } = sink
    else {
        panic!("expected a sink");
    };
    let step_spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&source_table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let ViewSpec::MultiAgg { mv_state, .. } = step_spec else {
        panic!("expected a multi aggregate step");
    };
    assert!(mv_state);
    let step = runtime.open_table_by_id(&source_table_id).await.unwrap();
    assert!(
        step.schema
            .field_with_name(lakesoul_ivm::IVM_ROW_COUNT_COLUMN)
            .is_ok(),
        "{:?}",
        step.schema
    );
    let states = runtime.list_states(&source_table_id).await.unwrap();
    assert!(
        states.iter().all(|state| state.role == StateRole::Mv),
        "{states:?}"
    );

    // An update accumulates into the MV state.
    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 12, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_label(runtime, &target).await,
        vec![
            ("1:a".to_string(), 12, "A".to_string()),
            ("2:b".to_string(), 20, "B".to_string()),
        ]
    );

    // Moving the group key retracts the old group and inserts the new one.
    source
        .append_batch(runtime.client(), source_batch(&[(1, "b", 12, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_label(runtime, &target).await,
        vec![
            ("1:b".to_string(), 12, "B".to_string()),
            ("2:b".to_string(), 20, "B".to_string()),
        ]
    );

    // Deleting the last source row of a group removes its state/MV row.
    source
        .append_batch(runtime.client(), source_batch(&[(2, "b", 20, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_label(runtime, &target).await,
        vec![("1:b".to_string(), 12, "B".to_string())]
    );

    // A changed aggregate definition rebuilds the MV-state step from scratch.
    let changed = format!(
        "INSERT INTO {} SELECT CAST(k AS VARCHAR) || ':' || g AS biz_key, \
         SUM(v * 2) AS sum_v, UPPER(g) AS label FROM {} GROUP BY k, g",
        target.table_name, source.table_name
    );
    let execution = executor.execute(&changed).await.unwrap();
    assert_eq!(execution.action.label(), "rebuild");
    assert_eq!(
        read_sum_label(runtime, &target).await,
        vec![("1:b".to_string(), 24, "B".to_string())]
    );
}

async fn read_sum_flag(
    runtime: &IvmRuntime,
    target: &IvmTable,
) -> Vec<(String, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select g, sum_v, has_big from mv order by g")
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
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let flags = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                keys.value(row).to_string(),
                sums.value(row),
                flags.value(row),
            ));
        }
    }
    rows
}

#[test_log::test(tokio::test)]
async fn indicator_max_uses_the_mv_as_state() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("mvflag_src_{suffix}")).await;
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("has_big", DataType::Int64, true),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mvflag_target_{suffix}"),
                table_path(&dir, "target"),
                target_schema,
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(v) AS sum_v, \
         MAX(CASE WHEN v > 10 THEN 1 ELSE 0 END) AS has_big FROM {} GROUP BY g",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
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
    assert_eq!(
        read_sum_flag(runtime, &target).await,
        vec![("a".to_string(), 30, 1), ("b".to_string(), 5, 0),]
    );

    // The indicator MAX is carried by a hidden count inside the MV state.
    let sink: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&target.table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let ViewSpec::Sink {
        source_table_id, ..
    } = sink
    else {
        panic!("expected a sink");
    };
    let step_spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&source_table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        step_spec,
        ViewSpec::MultiAgg { mv_state: true, .. }
    ));
    let step = runtime.open_table_by_id(&source_table_id).await.unwrap();
    assert!(
        step.schema.field_with_name("__ivm_cnt_has_big").is_ok(),
        "{:?}",
        step.schema
    );
    let states = runtime.list_states(&source_table_id).await.unwrap();
    assert!(
        states.iter().all(|state| state.role == StateRole::Mv),
        "{states:?}"
    );

    // A second matching row keeps the flag at 1 while the sum grows.
    source
        .append_batch(runtime.client(), source_batch(&[(4, "a", 30, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_flag(runtime, &target).await,
        vec![("a".to_string(), 60, 1), ("b".to_string(), 5, 0),]
    );

    // Removing one of the two matching rows keeps the maximum at 1.
    source
        .append_batch(runtime.client(), source_batch(&[(2, "a", 20, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_flag(runtime, &target).await,
        vec![("a".to_string(), 40, 1), ("b".to_string(), 5, 0),]
    );

    // Removing the last matching row drops the maximum back to 0.
    source
        .append_batch(runtime.client(), source_batch(&[(4, "a", 30, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_flag(runtime, &target).await,
        vec![("a".to_string(), 10, 0), ("b".to_string(), 5, 0),]
    );

    // Deleting the last source row of the group removes its state/MV row.
    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 10, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_flag(runtime, &target).await,
        vec![("b".to_string(), 5, 0)]
    );
}

#[test_log::test(tokio::test)]
async fn current_timestamp_does_not_change_the_definition_identity() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("ts_src_{suffix}")).await;
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sink_ts_mv_{suffix}"),
                table_path(&dir, "mv"),
                Arc::new(Schema::new(vec![
                    Field::new("k", DataType::Int64, false),
                    Field::new("sum_v", DataType::Int64, true),
                    Field::new(
                        "process_time",
                        DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, None),
                        true,
                    ),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT k, SUM(v) AS sum_v, CURRENT_TIMESTAMP AS process_time \
         FROM {} GROUP BY k",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 10, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");

    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 12, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(read_k_sum(executor.runtime(), &target).await, vec![(1, 12)]);
}

async fn read_k_sum(runtime: &IvmRuntime, target: &IvmTable) -> Vec<(i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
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
async fn target_partition_may_move_without_being_in_the_primary_key() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sink_part_src_{suffix}"),
                table_path(&dir, "src"),
                Arc::new(Schema::new(vec![
                    Field::new("k", DataType::Int64, false),
                    Field::new("stat", DataType::Int64, false),
                    Field::new("v", DataType::Int64, false),
                    Field::new(CHANGE, DataType::Utf8, false),
                ])),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE),
        )
        .await
        .unwrap();
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_sink_part_mv_{suffix}"),
                table_path(&dir, "mv"),
                Arc::new(Schema::new(vec![
                    Field::new("k", DataType::Int64, false),
                    Field::new("stat", DataType::Int64, false),
                    Field::new("sum_v", DataType::Int64, true),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_range_partition_columns(vec!["stat".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT k, stat, SUM(v) AS sum_v FROM {} GROUP BY k, stat",
        target.table_name, source.table_name
    );
    let source_batch = |rows: &[(i64, i64, i64, &str)]| {
        RecordBatch::try_new(
            source.schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            ],
        )
        .unwrap()
    };
    let runtime = executor.runtime();
    source
        .append_batch(runtime.client(), source_batch(&[(1, 100, 10, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_partitioned_target(executor.runtime(), &target).await,
        vec![(1, 100, 10)]
    );

    // The same key moves to another partition: the sink deletes the old
    // partition row and inserts the new one.
    source
        .append_batch(runtime.client(), source_batch(&[(1, 200, 20, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_partitioned_target(executor.runtime(), &target).await,
        vec![(1, 200, 20)]
    );

    source
        .append_batch(runtime.client(), source_batch(&[(1, 200, 20, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert!(
        read_partitioned_target(executor.runtime(), &target)
            .await
            .is_empty()
    );
}

async fn read_partitioned_target(
    runtime: &IvmRuntime,
    target: &IvmTable,
) -> Vec<(i64, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select k, stat, sum_v from mv order by k, stat")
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
        let stats = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let amounts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((keys.value(row), stats.value(row), amounts.value(row)));
        }
    }
    rows
}

async fn read_sum_avg_cnt(
    runtime: &IvmRuntime,
    target: &IvmTable,
) -> Vec<(String, i64, i128, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select g, sum_v, avg_v, cnt, cnt_v from mv order by g")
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
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let avgs = batch
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let counts = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let value_counts = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                keys.value(row).to_string(),
                sums.value(row),
                avgs.value(row),
                counts.value(row),
                value_counts.value(row),
            ));
        }
    }
    rows
}

/// A mixed SUM/COUNT/AVG statement over decimal AVG is maintained by the
/// per-group accumulator state inside the step MV: the refresh folds only the
/// delta into the group's sum/count columns instead of re-reading the group's
/// source rows.
#[test_log::test(tokio::test)]
async fn count_and_avg_use_the_mv_as_state() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("mvcnt_src_{suffix}")).await;
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("avg_v", DataType::Decimal128(22, 6), true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("cnt_v", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mvcnt_target_{suffix}"),
                table_path(&dir, "target"),
                target_schema,
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(v) AS sum_v, \
         AVG(CAST(v AS DECIMAL(18,2))) AS avg_v, \
         COUNT(*) AS cnt, COUNT(v) AS cnt_v FROM {} GROUP BY g",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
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
    assert_eq!(
        read_sum_avg_cnt(runtime, &target).await,
        vec![
            ("a".to_string(), 30, 15_000_000, 2, 2),
            ("b".to_string(), 5, 5_000_000, 1, 1),
        ]
    );

    // The step is the MV-as-state layout: hidden average sum/count columns,
    // and no separate row state.
    let sink: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&target.table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let ViewSpec::Sink {
        source_table_id, ..
    } = sink
    else {
        panic!("expected a sink");
    };
    let step_spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&source_table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        step_spec,
        ViewSpec::MultiAgg { mv_state: true, .. }
    ));
    let step = runtime.open_table_by_id(&source_table_id).await.unwrap();
    assert!(
        step.schema.field_with_name("__ivm_avgsum_avg_v").is_ok(),
        "{:?}",
        step.schema
    );
    assert!(
        step.schema.field_with_name("__ivm_avgcnt_avg_v").is_ok(),
        "{:?}",
        step.schema
    );
    let states = runtime.list_states(&source_table_id).await.unwrap();
    assert!(
        states.iter().all(|state| state.role == StateRole::Mv),
        "{states:?}"
    );

    // One more row in group a.
    source
        .append_batch(runtime.client(), source_batch(&[(4, "a", 30, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_avg_cnt(runtime, &target).await,
        vec![
            ("a".to_string(), 60, 20_000_000, 3, 3),
            ("b".to_string(), 5, 5_000_000, 1, 1),
        ]
    );

    // Deleting a row subtracts it from every accumulator.
    source
        .append_batch(runtime.client(), source_batch(&[(2, "a", 20, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_avg_cnt(runtime, &target).await,
        vec![
            ("a".to_string(), 40, 20_000_000, 2, 2),
            ("b".to_string(), 5, 5_000_000, 1, 1),
        ]
    );

    // Deleting the last rows of a group removes it.
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 10, "delete"), (4, "a", 30, "delete")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_avg_cnt(runtime, &target).await,
        vec![("b".to_string(), 5, 5_000_000, 1, 1)]
    );

    // Moving a row to another group subtracts it from the old group and adds
    // it to the new one.
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(3, "b", 5, "delete"), (3, "a", 7, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_sum_avg_cnt(runtime, &target).await,
        vec![("a".to_string(), 7, 7_000_000, 1, 1)]
    );
}

async fn read_global_summary(
    runtime: &IvmRuntime,
    target: &IvmTable,
) -> Vec<(i64, Option<i64>, Option<f64>, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select id, sum_v, avg_v, cnt from mv order by id")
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
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let avgs = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let counts = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                if sums.is_null(row) {
                    None
                } else {
                    Some(sums.value(row))
                },
                if avgs.is_null(row) {
                    None
                } else {
                    Some(avgs.value(row))
                },
                counts.value(row),
            ));
        }
    }
    rows
}

async fn read_global_full_summary(
    runtime: &IvmRuntime,
    target: &IvmTable,
) -> Vec<(i64, Option<i64>, Option<f64>, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select id, sum_v, avg_v, cnt, cnt_v from mv order by id")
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
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let avgs = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let counts = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let value_counts = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                (!sums.is_null(row)).then(|| sums.value(row)),
                (!avgs.is_null(row)).then(|| avgs.value(row)),
                counts.value(row),
                value_counts.value(row),
            ));
        }
    }
    rows
}

async fn read_global_decimal_summary(
    runtime: &IvmRuntime,
    target: &IvmTable,
) -> Vec<(i64, Option<i64>, Option<i128>, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select id, sum_v, avg_v, cnt from mv order by id")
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
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let avgs = batch
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let counts = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                (!sums.is_null(row)).then(|| sums.value(row)),
                (!avgs.is_null(row)).then(|| avgs.value(row)),
                counts.value(row),
            ));
        }
    }
    rows
}

/// A global (no `GROUP BY`) computed aggregate is maintained by the
/// MV-as-state layout under a synthesized constant group key: the refresh
/// folds the delta into the single accumulator row, and an empty source
/// still yields exactly one row (NULL sum/average, zero count).
#[test_log::test(tokio::test)]
async fn global_aggregate_uses_the_mv_as_state() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("mvglobal_src_{suffix}")).await;
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("avg_v", DataType::Decimal128(22, 6), true),
        Field::new("cnt", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_mvglobal_target_{suffix}"),
                table_path(&dir, "target"),
                target_schema,
            )
            .with_primary_keys(vec!["id".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS id, SUM(v) AS sum_v, \
         AVG(CAST(v AS DECIMAL(18,2))) AS avg_v, COUNT(*) AS cnt FROM {}",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();

    // Empty source: the global aggregate is still one summary row.
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "bootstrap");
    assert_eq!(
        read_global_decimal_summary(runtime, &target).await,
        vec![(1, None, None, 0)]
    );

    let sink: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&target.table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let ViewSpec::Sink {
        source_table_id, ..
    } = sink
    else {
        panic!("expected a sink");
    };
    let step_spec: ViewSpec = serde_json::from_value(
        runtime
            .metadata()
            .get_view_spec(&source_table_id)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(matches!(
        step_spec,
        ViewSpec::MultiAgg { mv_state: true, .. }
    ));
    let step = runtime.open_table_by_id(&source_table_id).await.unwrap();
    assert!(
        step.schema.field_with_name("__ivm_global").is_ok(),
        "{:?}",
        step.schema
    );
    let states = runtime.list_states(&source_table_id).await.unwrap();
    assert!(
        states.iter().all(|state| state.role == StateRole::Mv),
        "{states:?}"
    );

    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 10, "insert"), (2, "a", 20, "insert")]),
        )
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_global_decimal_summary(runtime, &target).await,
        vec![(1, Some(30), Some(15_000_000), 2)]
    );

    source
        .append_batch(runtime.client(), source_batch(&[(2, "a", 20, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_global_decimal_summary(runtime, &target).await,
        vec![(1, Some(10), Some(10_000_000), 1)]
    );

    // Deleting the last row returns to the empty summary row, not to zero
    // rows.
    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", 10, "delete")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_global_decimal_summary(runtime, &target).await,
        vec![(1, None, None, 0)]
    );

    // And the accumulator resumes from there.
    source
        .append_batch(runtime.client(), source_batch(&[(3, "a", 7, "insert")]))
        .await
        .unwrap();
    let execution = executor.execute(&statement).await.unwrap();
    assert_eq!(execution.action.label(), "incremental");
    assert_eq!(
        read_global_decimal_summary(runtime, &target).await,
        vec![(1, Some(7), Some(7_000_000), 1)]
    );
}

fn nullable_source_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
        Field::new(CHANGE, DataType::Utf8, false),
    ]))
}

fn nullable_source_batch(rows: &[(i64, &str, Option<i64>, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        nullable_source_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap()
}

async fn read_nullable_group_aggregates(
    runtime: &IvmRuntime,
    target: &IvmTable,
) -> Vec<(String, Option<i64>, Option<f64>, i64, i64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(target)))
        .unwrap();
    let batches = context
        .sql("select g, sum_v, avg_v, cnt, cnt_v from mv order by g")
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
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let avgs = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let counts = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let value_counts = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                keys.value(row).to_string(),
                (!sums.is_null(row)).then(|| sums.value(row)),
                (!avgs.is_null(row)).then(|| avgs.value(row)),
                counts.value(row),
                value_counts.value(row),
            ));
        }
    }
    rows
}

/// F1: a live group whose SUM has no non-NULL contributors is NULL, while a
/// genuine sum of zero stays zero.
#[test_log::test(tokio::test)]
async fn sum_returns_null_when_no_non_null_contributors_remain() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_null_sum_src_{suffix}"),
                table_path(&dir, "src"),
                nullable_source_schema(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE),
        )
        .await
        .unwrap();
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("avg_v", DataType::Float64, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("cnt_v", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_null_sum_target_{suffix}"),
                table_path(&dir, "target"),
                target_schema,
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(v) AS sum_v, AVG(v) AS avg_v, \
         COUNT(*) AS cnt, COUNT(v) AS cnt_v FROM {} GROUP BY g",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
            runtime.client(),
            nullable_source_batch(&[
                (1, "a", Some(10), "insert"),
                (2, "a", None, "insert"),
                (3, "b", Some(1), "insert"),
                (4, "b", Some(-1), "insert"),
            ]),
        )
        .await
        .unwrap();
    assert_eq!(
        executor.execute(&statement).await.unwrap().action.label(),
        "bootstrap"
    );
    assert_eq!(
        read_nullable_group_aggregates(runtime, &target).await,
        vec![
            ("a".to_string(), Some(10), Some(10.0), 2, 1),
            ("b".to_string(), Some(0), Some(0.0), 2, 2),
        ]
    );
    source
        .append_batch(
            runtime.client(),
            nullable_source_batch(&[(1, "a", Some(10), "delete")]),
        )
        .await
        .unwrap();
    assert_eq!(
        executor.execute(&statement).await.unwrap().action.label(),
        "incremental"
    );
    assert_eq!(
        read_nullable_group_aggregates(runtime, &target).await,
        vec![
            ("a".to_string(), None, None, 1, 0),
            ("b".to_string(), Some(0), Some(0.0), 2, 2),
        ]
    );
}

/// F1 global: an all-NULL bootstrap is NULL, and a nullable CASE SUM returns
/// NULL after its only matching row is deleted.
#[test_log::test(tokio::test)]
async fn global_all_null_sum_and_case_sum_are_null_safe() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_null_global_src_{suffix}"),
                table_path(&dir, "src"),
                nullable_source_schema(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE),
        )
        .await
        .unwrap();
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sum_v", DataType::Int64, true),
        Field::new("avg_v", DataType::Float64, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("cnt_v", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_null_global_target_{suffix}"),
                table_path(&dir, "target"),
                target_schema,
            )
            .with_primary_keys(vec!["id".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS id, SUM(v) AS sum_v, AVG(v) AS avg_v, \
         COUNT(*) AS cnt, COUNT(v) AS cnt_v FROM {}",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
            runtime.client(),
            nullable_source_batch(&[(1, "a", None, "insert")]),
        )
        .await
        .unwrap();
    assert_eq!(
        executor.execute(&statement).await.unwrap().action.label(),
        "bootstrap"
    );
    let rows = read_global_full_summary(runtime, &target).await;
    assert_eq!(rows, vec![(1, None, None, 1, 0)]);

    let case_target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_null_case_target_{suffix}"),
                table_path(&dir, "case_target"),
                Arc::new(Schema::new(vec![
                    Field::new("g", DataType::Utf8, false),
                    Field::new("sum_v", DataType::Int64, true),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let case_statement = format!(
        "INSERT INTO {} SELECT g, SUM(CASE WHEN v > 1 THEN v END) AS sum_v \
         FROM {} GROUP BY g",
        case_target.table_name, source.table_name
    );
    assert_eq!(
        executor
            .execute(&case_statement)
            .await
            .unwrap()
            .action
            .label(),
        "bootstrap"
    );
    let read_case = |runtime: &IvmRuntime| {
        let context = SessionContext::new();
        context
            .register_table("mv", Arc::new(runtime.table_provider(&case_target)))
            .unwrap();
        async move {
            let batches = context
                .sql("select g, sum_v from mv order by g")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .is_null(0)
        }
    };
    assert!(read_case(runtime).await);
    source
        .append_batch(
            runtime.client(),
            nullable_source_batch(&[(2, "a", Some(5), "insert")]),
        )
        .await
        .unwrap();
    executor.execute(&case_statement).await.unwrap();
    assert!(!read_case(runtime).await);
    source
        .append_batch(
            runtime.client(),
            nullable_source_batch(&[(2, "a", Some(5), "delete")]),
        )
        .await
        .unwrap();
    executor.execute(&case_statement).await.unwrap();
    assert!(read_case(runtime).await);
}

/// F2: a retraction from a floating-point accumulator must not lose the
/// surviving row, and integer AVG uses an exact integer sum.
#[test_log::test(tokio::test)]
async fn float_sum_and_integer_avg_recover_after_retraction() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let float_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Float64, false),
        Field::new(CHANGE, DataType::Utf8, false),
    ]));
    let float_source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_float_src_{suffix}"),
                table_path(&dir, "float_src"),
                float_schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE),
        )
        .await
        .unwrap();
    let float_batch = |rows: &[(i64, &str, f64, &str)]| {
        RecordBatch::try_new(
            float_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    };
    let target_schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("sum_v", DataType::Float64, true),
        Field::new("avg_v", DataType::Float64, true),
        Field::new("cnt", DataType::Int64, false),
        Field::new("cnt_v", DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]));
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_float_target_{suffix}"),
                table_path(&dir, "float_target"),
                target_schema,
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT g, SUM(v) AS sum_v, AVG(v) AS avg_v, \
         COUNT(*) AS cnt, COUNT(v) AS cnt_v FROM {} GROUP BY g",
        target.table_name, float_source.table_name
    );
    let runtime = executor.runtime();
    float_source
        .append_batch(
            runtime.client(),
            float_batch(&[(1, "a", 1e20, "insert"), (2, "a", 1.0, "insert")]),
        )
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    float_source
        .append_batch(runtime.client(), float_batch(&[(1, "a", 1e20, "delete")]))
        .await
        .unwrap();
    assert_eq!(
        executor.execute(&statement).await.unwrap().action.label(),
        "incremental"
    );
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(&target)))
        .unwrap();
    let batches = context
        .sql("select sum_v, avg_v, cnt, cnt_v from mv")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let sums = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    let avgs = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!((sums.value(0), avgs.value(0)), (1.0, 1.0));
    float_source
        .append_batch(runtime.client(), float_batch(&[(3, "a", 7.0, "insert")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    let batches = context
        .sql("select sum_v, avg_v from mv")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let sums = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    let avgs = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!((sums.value(0), avgs.value(0)), (8.0, 4.0));

    // BIGINT AVG through DataFusion's CAST(v AS DOUBLE) coercion keeps an
    // exact integer sum.
    let int_source = source(&runtime, &dir, &format!("mvcnt_bigint_src_{suffix}")).await;
    let int_target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_bigint_avg_target_{suffix}"),
                table_path(&dir, "int_target"),
                Arc::new(Schema::new(vec![
                    Field::new("g", DataType::Utf8, false),
                    Field::new("sum_v", DataType::Int64, true),
                    Field::new("avg_v", DataType::Float64, true),
                    Field::new("cnt", DataType::Int64, false),
                    Field::new("cnt_v", DataType::Int64, false),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let int_statement = format!(
        "INSERT INTO {} SELECT g, SUM(v) AS sum_v, AVG(CAST(v AS DOUBLE)) AS avg_v, \
         COUNT(*) AS cnt, COUNT(v) AS cnt_v FROM {} GROUP BY g",
        int_target.table_name, int_source.table_name
    );
    int_source
        .append_batch(
            runtime.client(),
            source_batch(&[
                (1, "a", 9_007_199_254_740_992, "insert"),
                (2, "a", 1, "insert"),
            ]),
        )
        .await
        .unwrap();
    executor.execute(&int_statement).await.unwrap();
    int_source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 9_007_199_254_740_992, "delete")]),
        )
        .await
        .unwrap();
    executor.execute(&int_statement).await.unwrap();
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(&int_target)))
        .unwrap();
    let batches = context
        .sql("select sum_v, avg_v from mv")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let sums = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let avgs = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!((sums.value(0), avgs.value(0)), (1, 1.0));
}

/// F3: the simple grouped AVG shape accepts a preserved decimal cast and
/// matches DataFusion's decimal average result.
#[test_log::test(tokio::test)]
async fn decimal_avg_through_groups_schema_and_refresh() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("mvdec_src_{suffix}")).await;
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_dec_avg_target_{suffix}"),
                table_path(&dir, "target"),
                Arc::new(Schema::new(vec![
                    Field::new("g", DataType::Utf8, false),
                    Field::new("avg_v", DataType::Decimal128(22, 6), true),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT g, AVG(CAST(v AS DECIMAL(18,2))) AS avg_v \
         FROM {} GROUP BY g",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(1, "a", 10, "insert"), (2, "a", 1, "insert")]),
        )
        .await
        .unwrap();
    assert_eq!(
        executor.execute(&statement).await.unwrap().action.label(),
        "bootstrap"
    );
    let read_avg = |runtime: &IvmRuntime| {
        let context = SessionContext::new();
        context
            .register_table("mv", Arc::new(runtime.table_provider(&target)))
            .unwrap();
        async move {
            let batches = context
                .sql("select avg_v from mv")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let values = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap();
            values.value(0)
        }
    };
    assert_eq!(read_avg(runtime).await, 5_500_000);
    source
        .append_batch(runtime.client(), source_batch(&[(2, "a", 1, "delete")]))
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(read_avg(runtime).await, 10_000_000);
}

/// F4: a source column named `w` does not collide with the signed weight
/// alias on the global accumulator path.
#[test_log::test(tokio::test)]
async fn global_aggregate_with_source_column_named_w_bootstraps() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("w", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new(CHANGE, DataType::Utf8, false),
    ]));
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_w_src_{suffix}"),
                table_path(&dir, "src"),
                schema.clone(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE),
        )
        .await
        .unwrap();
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
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_w_target_{suffix}"),
                table_path(&dir, "target"),
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("sum_v", DataType::Int64, true),
                    Field::new("avg_v", DataType::Float64, true),
                    Field::new("cnt", DataType::Int64, false),
                    Field::new("cnt_v", DataType::Int64, false),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["id".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT 1 AS id, SUM(v) AS sum_v, AVG(v) AS avg_v, \
         COUNT(*) AS cnt, COUNT(v) AS cnt_v FROM {}",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
            runtime.client(),
            batch(&[(1, 100, 10, "insert"), (2, 200, 20, "insert")]),
        )
        .await
        .unwrap();
    assert_eq!(
        executor.execute(&statement).await.unwrap().action.label(),
        "bootstrap"
    );
    assert_eq!(
        read_global_full_summary(runtime, &target).await,
        vec![(1, Some(30), Some(15.0), 2, 2)]
    );
}

/// New F1: integer AVG must not overflow an Int64 hidden sum (2^62 + 2^62).
#[test_log::test(tokio::test)]
async fn integer_avg_does_not_wrap_at_two_pow_62() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("mvintavg_src_{suffix}")).await;
    let group_target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("mvintavg_group_{suffix}"),
                table_path(&dir, "group_target"),
                Arc::new(Schema::new(vec![
                    Field::new("g", DataType::Utf8, false),
                    Field::new("avg_v", DataType::Float64, true),
                    Field::new("cnt", DataType::Int64, false),
                    Field::new("cnt_v", DataType::Int64, false),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let global_target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("mvintavg_global_{suffix}"),
                table_path(&dir, "global_target"),
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("avg_v", DataType::Float64, true),
                    Field::new("cnt", DataType::Int64, false),
                    Field::new("cnt_v", DataType::Int64, false),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["id".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let group_statement = format!(
        "INSERT INTO {} SELECT g, AVG(v) AS avg_v, COUNT(*) AS cnt, \
         COUNT(v) AS cnt_v FROM {} GROUP BY g",
        group_target.table_name, source.table_name
    );
    let global_statement = format!(
        "INSERT INTO {} SELECT 1 AS id, AVG(v) AS avg_v, COUNT(*) AS cnt, \
         COUNT(v) AS cnt_v FROM {}",
        global_target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    let big = 1i64 << 62;
    source
        .append_batch(runtime.client(), source_batch(&[(1, "a", big, "insert")]))
        .await
        .unwrap();
    executor.execute(&group_statement).await.unwrap();
    executor.execute(&global_statement).await.unwrap();
    let read_avg = |runtime: &IvmRuntime, target: &IvmTable| {
        let context = SessionContext::new();
        context
            .register_table("mv", Arc::new(runtime.table_provider(target)))
            .unwrap();
        async move {
            let batches = context
                .sql("select avg_v, cnt, cnt_v from mv")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let avgs = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            let counts = batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let value_counts = batches[0]
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (avgs.value(0), counts.value(0), value_counts.value(0))
        }
    };
    assert_eq!(read_avg(runtime, &group_target).await, (big as f64, 1, 1));
    assert_eq!(read_avg(runtime, &global_target).await, (big as f64, 1, 1));
    source
        .append_batch(runtime.client(), source_batch(&[(2, "a", big, "insert")]))
        .await
        .unwrap();
    executor.execute(&group_statement).await.unwrap();
    executor.execute(&global_statement).await.unwrap();
    assert_eq!(read_avg(runtime, &group_target).await, (big as f64, 2, 2));
    assert_eq!(read_avg(runtime, &global_target).await, (big as f64, 2, 2));
}

/// New F2: an explicit DOUBLE cast rounds each row before AVG.  The rendered
/// call looks like the implicit integer AVG coercion, so this stays on the
/// row/recompute path.
#[test_log::test(tokio::test)]
async fn explicit_double_cast_avg_preserves_per_row_rounding() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let source = source(&runtime, &dir, &format!("mvdblavg_src_{suffix}")).await;
    let target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("mvdblavg_target_{suffix}"),
                table_path(&dir, "target"),
                Arc::new(Schema::new(vec![
                    Field::new("g", DataType::Utf8, false),
                    Field::new("avg_v", DataType::Float64, true),
                    Field::new("cnt", DataType::Int64, false),
                    Field::new("cnt_v", DataType::Int64, false),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let statement = format!(
        "INSERT INTO {} SELECT g, AVG(CAST(v AS DOUBLE)) AS avg_v, \
         COUNT(*) AS cnt, COUNT(v) AS cnt_v FROM {} GROUP BY g",
        target.table_name, source.table_name
    );
    let runtime = executor.runtime();
    source
        .append_batch(
            runtime.client(),
            source_batch(&[
                (1, "a", 9_007_199_254_740_993, "insert"),
                (2, "a", -9_007_199_254_740_992, "insert"),
            ]),
        )
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    let read_avg = |runtime: &IvmRuntime| {
        let context = SessionContext::new();
        context
            .register_table("mv", Arc::new(runtime.table_provider(&target)))
            .unwrap();
        async move {
            let batches = context
                .sql("select avg_v from mv")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
        }
    };
    assert_eq!(read_avg(runtime).await, 0.0);
    source
        .append_batch(
            runtime.client(),
            source_batch(&[(2, "a", -9_007_199_254_740_992, "delete")]),
        )
        .await
        .unwrap();
    executor.execute(&statement).await.unwrap();
    assert_eq!(read_avg(runtime).await, 9_007_199_254_740_992.0);
}

/// New F3: decimal AVG widens before summation where DataFusion does, for both
/// the simple SumCount path and the mixed MultiAgg path.
#[test_log::test(tokio::test)]
async fn wide_decimal_avg_uses_a_wider_accumulator() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let sum_source = source(&runtime, &dir, &format!("mvwide_src_{suffix}")).await;
    let sum_count_target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("mvwide_sc_target_{suffix}"),
                table_path(&dir, "sc_target"),
                Arc::new(Schema::new(vec![
                    Field::new("g", DataType::Utf8, false),
                    Field::new("avg_v", DataType::Decimal128(38, 24), true),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let sc_statement = format!(
        "INSERT INTO {} SELECT g, AVG(CAST(v AS DECIMAL(34,20))) AS avg_v \
         FROM {} GROUP BY g",
        sum_count_target.table_name, sum_source.table_name
    );
    let runtime = executor.runtime();
    const ROWS: i64 = 40_000;
    const VALUE: i64 = 90_000_000_000_000;
    let rows = (0..ROWS)
        .map(|key| (key, "a", VALUE, "insert"))
        .collect::<Vec<_>>();
    sum_source
        .append_batch(runtime.client(), source_batch(&rows))
        .await
        .unwrap();
    executor.execute(&sc_statement).await.unwrap();
    let expected_sc = i128::from(VALUE) * 10i128.pow(24);
    let read_decimal = |runtime: &IvmRuntime, target: &IvmTable| {
        let context = SessionContext::new();
        context
            .register_table("mv", Arc::new(runtime.table_provider(target)))
            .unwrap();
        async move {
            let batches = context
                .sql("select avg_v from mv")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(0)
        }
    };
    assert_eq!(read_decimal(runtime, &sum_count_target).await, expected_sc);

    // MultiAgg: AVG(DECIMAL(34,16)) needs Decimal256 for the hidden sum.
    let source2 = source(&runtime, &dir, &format!("mvwide_src2_{suffix}")).await;
    let multi_target = runtime
        .create_table(
            IvmTableOptions::new(
                format!("mvwide_ma_target_{suffix}"),
                table_path(&dir, "ma_target"),
                Arc::new(Schema::new(vec![
                    Field::new("g", DataType::Utf8, false),
                    Field::new("avg_v", DataType::Decimal128(38, 20), true),
                    Field::new("cnt", DataType::Int64, false),
                    Field::new("cnt_v", DataType::Int64, false),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ])),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let ma_statement = format!(
        "INSERT INTO {} SELECT g, AVG(CAST(v AS DECIMAL(34,16))) AS avg_v, \
         COUNT(*) AS cnt, COUNT(v) AS cnt_v FROM {} GROUP BY g",
        multi_target.table_name, source2.table_name
    );
    let value = 900_000_000_000_000_000i64;
    source2
        .append_batch(runtime.client(), source_batch(&[(1, "a", value, "insert")]))
        .await
        .unwrap();
    executor.execute(&ma_statement).await.unwrap();
    let expected_ma = i128::from(value) * 10i128.pow(20);
    assert_eq!(read_decimal(runtime, &multi_target).await, expected_ma);
    source2
        .append_batch(runtime.client(), source_batch(&[(2, "a", value, "insert")]))
        .await
        .unwrap();
    executor.execute(&ma_statement).await.unwrap();
    assert_eq!(read_decimal(runtime, &multi_target).await, expected_ma);
}

/// `(k, v, op)` rows of one append.
type AverageRow = (i64, &'static str, &'static str);
/// The value type, the names of the primary key and the group key, the
/// aggregates and one append per refresh.
type AverageCase<'a> = (DataType, [&'a str; 2], &'a str, [&'a [AverageRow]; 3]);

/// Compare each view with a fresh SELECT after a first load and two refreshes,
/// which have to stay incremental.
async fn assert_matches_a_fresh_select(cases: &[AverageCase<'_>]) {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let executor = IvmSqlExecutor::new(runtime);
    let runtime = executor.runtime();
    let dir = tempdir().unwrap();
    for (value_type, [primary_key, key], aggregates, steps) in cases {
        let tag = uuid::Uuid::new_v4().simple().to_string();
        let schema = Arc::new(Schema::new(vec![
            Field::new(*primary_key, DataType::Int64, false),
            Field::new(*key, DataType::Utf8, false),
            Field::new("v", value_type.clone(), false),
            Field::new(CHANGE, DataType::Utf8, false),
        ]));
        let source = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_fresh_src_{tag}"),
                    table_path(&dir, &format!("src_{tag}")),
                    schema.clone(),
                )
                .with_primary_keys(vec![primary_key.to_string()])
                .with_cdc_column(CHANGE),
            )
            .await
            .unwrap();
        let query = format!(
            "SELECT {key}, {aggregates} FROM {} GROUP BY {key}",
            source.table_name
        );
        let context = SessionContext::new();
        context
            .register_table(
                source.table_name.as_str(),
                Arc::new(runtime.table_provider(&source)),
            )
            .unwrap();
        // The target has the columns of the SELECT.
        let selected = context
            .sql(&query)
            .await
            .unwrap()
            .schema()
            .as_arrow()
            .clone();
        let mut fields = selected
            .fields()
            .iter()
            .map(|field| {
                let nullable = field.name() != key;
                Field::new(field.name(), field.data_type().clone(), nullable)
            })
            .collect::<Vec<_>>();
        fields.push(Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false));
        fields.push(Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false));
        let target = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_fresh_target_{tag}"),
                    table_path(&dir, &format!("target_{tag}")),
                    Arc::new(Schema::new(fields)),
                )
                .with_primary_keys(vec![key.to_string()]),
            )
            .await
            .unwrap();
        let columns = selected
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>()
            .join(", ");
        for (step, rows) in steps.iter().enumerate() {
            let values = StringArray::from_iter_values(rows.iter().map(|row| row.1));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|_| "a"))),
                    arrow::compute::cast(&values, value_type).unwrap(),
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
                ],
            )
            .unwrap();
            source.append_batch(runtime.client(), batch).await.unwrap();
            let label = format!("{aggregates} over {value_type} by {key}, step {step}");
            let statement = format!("INSERT INTO {} {query}", target.table_name);
            let action = executor.execute(&statement).await.unwrap().action;
            let expected_action = if step == 0 {
                "bootstrap"
            } else {
                "incremental"
            };
            assert_eq!(action.label(), expected_action, "{label}");

            let context = SessionContext::new();
            for table in [&source, &target] {
                context
                    .register_table(
                        table.table_name.as_str(),
                        Arc::new(runtime.table_provider(table)),
                    )
                    .unwrap();
            }
            let read = async |sql: String| {
                let batches = context.sql(&sql).await.unwrap().collect().await.unwrap();
                arrow::util::pretty::pretty_format_batches(&batches)
                    .unwrap()
                    .to_string()
            };
            let maintained =
                read(format!("SELECT {columns} FROM {}", target.table_name)).await;
            let fresh = read(format!("SELECT {columns} FROM ({query})")).await;
            assert_eq!(maintained, fresh, "{label}");
            assert!(maintained.contains("| a "), "{label}: no group a");
        }
    }
}

/// A lone AVG has no COUNTs beside it, so it stays on the SumCount path (#1551).
#[test_log::test(tokio::test)]
async fn lone_bigint_avg_matches_a_fresh_select() {
    let two_pow_62 = "4611686018427387904";
    let two_pow_53 = "9007199254740992";
    assert_matches_a_fresh_select(&[
        // The BIGINT sum of the large values overflows.
        (
            DataType::Int64,
            ["k", "g"],
            "AVG(v) AS a",
            [
                &[(1, two_pow_62, "insert")],
                &[(2, two_pow_62, "insert")],
                &[(1, two_pow_62, "delete")],
            ],
        ),
        // The cast rounds the first value before it is averaged.
        (
            DataType::Int64,
            ["k", "g"],
            "AVG(CAST(v AS DOUBLE)) AS a",
            [
                &[
                    (1, "9007199254740993", "insert"),
                    (2, "-9007199254740992", "insert"),
                ],
                &[(3, "2", "insert")],
                &[(2, "-9007199254740992", "delete")],
            ],
        ),
        // The small value survives the delete of a large one.
        (
            DataType::Int64,
            ["k", "g"],
            "AVG(v) AS a",
            [
                &[(1, two_pow_53, "insert"), (2, "1", "insert")],
                &[(1, two_pow_53, "delete")],
                &[(3, "7", "insert")],
            ],
        ),
    ])
    .await;
}

/// The names of all tables, subqueries and aliases in the refresh SQL that
/// recomputes groups, and the short aliases it had before.
const REFRESH_SQL_NAMES: [&str; 25] = [
    "s",
    "p",
    "src",
    "o",
    "a",
    "r",
    "u",
    "t",
    "l",
    "m",
    "mv",
    "old",
    "delta",
    "lookup",
    "lookup_delta",
    "affected",
    "group_now",
    "already",
    "active",
    "retained",
    "deletes",
    "inserts",
    "delta_groups",
    "delta_pks",
    "old_groups",
];

/// Give the primary key, the group key and the results each of those names.
async fn assert_names_do_not_clash(value_type: DataType, average: &str) {
    let steps: [&[AverageRow]; 3] = [
        &[(1, "1", "insert"), (2, "1", "insert")],
        &[(3, "2", "insert")],
        &[(1, "1", "delete")],
    ];
    let count = REFRESH_SQL_NAMES.len();
    let name = |index: usize| REFRESH_SQL_NAMES[index % count];
    let aggregates = (0..count)
        .map(|index| format!("{average} AS {}", name(index + 2)))
        .collect::<Vec<_>>();
    let cases = (0..count)
        .map(|index| {
            let columns = [name(index + 1), name(index)];
            (
                value_type.clone(),
                columns,
                aggregates[index].as_str(),
                steps,
            )
        })
        .collect::<Vec<_>>();
    assert_matches_a_fresh_select(&cases).await;
}

#[test_log::test(tokio::test)]
async fn bigint_avg_columns_may_be_named_like_refresh_sql_tables() {
    assert_names_do_not_clash(DataType::Int64, "AVG(v)").await;
}

/// A decimal averages as a decimal, so AVG has to keep an explicit DOUBLE cast,
/// also beside a SUM or COUNT of the same column.
#[test_log::test(tokio::test)]
async fn decimal_avg_keeps_an_explicit_double_cast() {
    let ten_pow_20 = "100000000000000000000";
    let thirds: [&[AverageRow]; 3] = [
        &[(1, "1", "insert"), (2, "1", "insert")],
        &[(3, "2", "insert")],
        &[(1, "1", "delete")],
    ];
    let large_delete: [&[AverageRow]; 3] = [
        &[(1, ten_pow_20, "insert"), (2, "1", "insert")],
        &[(1, ten_pow_20, "delete")],
        &[(3, "7", "insert")],
    ];
    let average = "AVG(CAST(v AS DOUBLE)) AS a";
    let with_sum = "SUM(CAST(v AS DOUBLE)) AS s, AVG(CAST(v AS DOUBLE)) AS a";
    let with_count = "AVG(CAST(v AS DOUBLE)) AS a, COUNT(v) AS p";
    let narrow = DataType::Decimal128(10, 2);
    let wide = DataType::Decimal128(30, 2);
    assert_matches_a_fresh_select(&[
        (narrow.clone(), ["k", "g"], average, thirds),
        (narrow.clone(), ["k", "g"], with_sum, thirds),
        (narrow, ["k", "g"], with_count, thirds),
        (wide, ["k", "g"], average, large_delete),
    ])
    .await;
}

#[test_log::test(tokio::test)]
async fn decimal_avg_columns_may_be_named_like_refresh_sql_tables() {
    let average = "MIN(v) AS lowest, AVG(CAST(v AS DOUBLE))";
    assert_names_do_not_clash(DataType::Decimal128(10, 2), average).await;
}
