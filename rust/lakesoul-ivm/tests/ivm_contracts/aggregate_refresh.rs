// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the IVM runtime.
//!
//! They require a running PostgreSQL configured through `LAKESOUL_PG_*`
//! (the same service `rust-ci` provides) and create their own internal tables
//! under a temporary directory.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::functions_aggregate::{count::count, sum::sum};
use datafusion::prelude::{SessionContext, col, lit};
use lakesoul_ivm::{
    IVM_COUNT_COLUMN, IVM_ROW_KINDS_COLUMN, IVM_SUM_COLUMN, IvmRuntime, IvmTable,
    IvmTableOptions, SumCountView, sum_count_mv_schema,
};
use tempfile::tempdir;

fn source_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn source_batch(rows: &[(i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        source_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
        ],
    )
    .unwrap()
}

fn state_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("row_id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn state_batch(rows: &[(i64, i64, i64)]) -> RecordBatch {
    RecordBatch::try_new(
        state_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
        ],
    )
    .unwrap()
}

fn table_path(dir: &tempfile::TempDir, name: &str) -> String {
    format!("file://{}", dir.path().join(name).display())
}

/// Read the current state of a sum/count MV as `group -> (sum, count)`.
async fn mv_state(runtime: &IvmRuntime, mv: &IvmTable) -> HashMap<i64, (i64, i64)> {
    let mut state = HashMap::new();
    for batch in mv.read_current(runtime.client()).await.unwrap() {
        let schema = batch.schema();
        let key_index = schema.index_of("k").unwrap();
        let sum_index = schema.index_of(IVM_SUM_COLUMN).unwrap();
        let count_index = schema.index_of(IVM_COUNT_COLUMN).unwrap();
        let kind_index = schema.index_of(IVM_ROW_KINDS_COLUMN).unwrap();

        let keys = batch
            .column(key_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sums = batch
            .column(sum_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = batch
            .column(count_index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let kinds = batch
            .column(kind_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        for row in 0..batch.num_rows() {
            if kinds.value(row) == "insert" {
                state.insert(keys.value(row), (sums.value(row), counts.value(row)));
            }
        }
    }
    state
}

#[test_log::test(tokio::test)]
async fn sum_count_refresh_matches_full_aggregation() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let view_id = format!("sum_count_{suffix}");
    let source_name = format!("ivm_src_{suffix}");
    let mv_name = format!("ivm_mv_{suffix}");

    let source = runtime
        .create_table(IvmTableOptions::new(
            source_name.clone(),
            table_path(&dir, "src"),
            source_schema(),
        ))
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                mv_name.clone(),
                table_path(&dir, "mv"),
                sum_count_mv_schema("k"),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let view = SumCountView::new(
        view_id.clone(),
        source.clone(),
        mv.clone(),
        "k",
        Some("v".to_string()),
    );

    // Nothing committed yet: the refresh is a no-op and moves no cursor.
    assert_eq!(runtime.refresh_sum_count(&view).await.unwrap(), None);
    assert!(
        runtime
            .metadata()
            .list_cursors(&view_id)
            .await
            .unwrap()
            .is_empty()
    );

    // First window.
    source
        .append_batch(runtime.client(), source_batch(&[(1, 10), (2, 5)]))
        .await
        .unwrap();
    let epoch = runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_ne!(epoch, 0);
    assert_eq!(
        mv_state(&runtime, &mv).await,
        HashMap::from([(1, (10, 1)), (2, (5, 1))])
    );

    // Second window updates an existing group and adds a new one.
    source
        .append_batch(runtime.client(), source_batch(&[(1, 7), (3, 3)]))
        .await
        .unwrap();
    let second_epoch = runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_ne!(second_epoch, epoch);
    assert_eq!(
        mv_state(&runtime, &mv).await,
        HashMap::from([(1, (17, 2)), (2, (5, 1)), (3, (3, 1))])
    );

    // The cursor reached the latest source version (0 then 1).
    let cursors = runtime.metadata().list_cursors(&view_id).await.unwrap();
    assert_eq!(cursors.len(), 1);
    assert_eq!(
        cursors[0].partition_desc,
        lakesoul_io::constant::DEFAULT_PARTITION_DESC
    );
    assert_eq!(cursors[0].last_version, 1);
    assert!(cursors[0].last_timestamp > 0);

    // A refresh without new source commits does not write the MV again.
    let mv_version = runtime
        .client()
        .get_all_partition_info(&mv.table_id)
        .await
        .unwrap()[0]
        .version;
    assert_eq!(runtime.refresh_sum_count(&view).await.unwrap(), None);
    assert_eq!(
        runtime
            .client()
            .get_all_partition_info(&mv.table_id)
            .await
            .unwrap()[0]
            .version,
        mv_version
    );

    // The incrementally maintained state equals a full aggregation over the
    // source table.
    let context = SessionContext::new();
    let frame = context
        .read_batches(source.read_current(runtime.client()).await.unwrap())
        .unwrap()
        .aggregate(
            vec![col("k")],
            vec![
                sum(col("v")).alias(IVM_SUM_COLUMN),
                count(lit(1_i64)).alias(IVM_COUNT_COLUMN),
            ],
        )
        .unwrap();
    let mut expected = HashMap::new();
    for batch in frame.collect().await.unwrap() {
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
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            expected.insert(keys.value(row), (sums.value(row), counts.value(row)));
        }
    }
    assert_eq!(mv_state(&runtime, &mv).await, expected);

    runtime
        .client()
        .drop_table(&source_name, "default")
        .await
        .unwrap();
    runtime
        .client()
        .drop_table(&mv_name, "default")
        .await
        .unwrap();
}

#[test_log::test(tokio::test)]
async fn state_table_reads_rows_bucketed_by_key_prefix() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let name = format!("ivm_state_{suffix}");

    let state = runtime
        .create_table(
            IvmTableOptions::new(name.clone(), table_path(&dir, "state"), state_schema())
                .with_primary_keys(vec!["k".to_string(), "row_id".to_string()])
                .with_bucket_columns(vec!["k".to_string()]),
        )
        .await
        .unwrap();

    state
        .append_batch(runtime.client(), state_batch(&[(1, 1, 10), (2, 1, 20)]))
        .await
        .unwrap();
    state
        .append_batch(runtime.client(), state_batch(&[(1, 2, 30)]))
        .await
        .unwrap();

    let mut rows = Vec::new();
    for batch in state.read_current(runtime.client()).await.unwrap() {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let row_ids = batch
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
            rows.push((keys.value(row), row_ids.value(row), values.value(row)));
        }
    }
    rows.sort_unstable();
    assert_eq!(rows, vec![(1, 1, 10), (1, 2, 30), (2, 1, 20)]);

    runtime.client().drop_table(&name, "default").await.unwrap();
}

#[test_log::test(tokio::test)]
async fn refresh_is_idempotent_when_the_cursor_is_replayed() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let view_id = format!("sum_count_idem_{suffix}");
    let source_name = format!("ivm_src_idem_{suffix}");
    let mv_name = format!("ivm_mv_idem_{suffix}");

    let source = runtime
        .create_table(IvmTableOptions::new(
            source_name.clone(),
            table_path(&dir, "src"),
            source_schema(),
        ))
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                mv_name.clone(),
                table_path(&dir, "mv"),
                sum_count_mv_schema("k"),
            )
            .with_primary_keys(vec!["k".to_string()]),
        )
        .await
        .unwrap();
    let view = SumCountView::new(
        view_id.clone(),
        source.clone(),
        mv.clone(),
        "k",
        Some("v".to_string()),
    );

    source
        .append_batch(runtime.client(), source_batch(&[(1, 10), (2, 5)]))
        .await
        .unwrap();
    let first = runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    let state = mv_state(&runtime, &mv).await;
    let mv_version = runtime
        .client()
        .get_all_partition_info(&mv.table_id)
        .await
        .unwrap()[0]
        .version;

    // Simulate a crash after the MV commit but before the cursor advanced.
    runtime
        .metadata()
        .upsert_cursor(
            &view_id,
            &source.table_id,
            lakesoul_io::constant::DEFAULT_PARTITION_DESC,
            -1,
            0,
        )
        .await
        .unwrap();

    let replayed = runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    // the epoch is derived from the window, so the replay gets the same value
    assert_eq!(replayed, first);
    // and the state rows already carrying that epoch are not applied twice
    assert_eq!(mv_state(&runtime, &mv).await, state);
    assert_eq!(
        runtime
            .client()
            .get_all_partition_info(&mv.table_id)
            .await
            .unwrap()[0]
            .version,
        mv_version
    );

    let cursors = runtime.metadata().list_cursors(&view_id).await.unwrap();
    assert_eq!(cursors.len(), 1);
    assert_eq!(cursors[0].last_version, 0);

    runtime
        .client()
        .drop_table(&source_name, "default")
        .await
        .unwrap();
    runtime
        .client()
        .drop_table(&mv_name, "default")
        .await
        .unwrap();
}

async fn read_having_rows(
    runtime: &IvmRuntime,
    mv: &IvmTable,
    key_column: &str,
) -> Vec<(String, f64)> {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql(&format!(
            "select cast({key_column} as varchar), cast(sum_v as double) from mv \
             where \"{IVM_ROW_KINDS_COLUMN}\" = 'insert' order by 1"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let key_col = arrow::compute::cast(batch.column(0), &DataType::Utf8).unwrap();
        let sum_col = arrow::compute::cast(batch.column(1), &DataType::Float64).unwrap();
        let keys = key_col.as_any().downcast_ref::<StringArray>().unwrap();
        let sums = sum_col
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((keys.value(row).to_string(), sums.value(row)));
        }
    }
    rows
}

/// A hidden HAVING group kept in the accumulator state must be published
/// incrementally when a second source row pushes it over the threshold.
#[test_log::test(tokio::test)]
async fn having_sum_publishes_hidden_group_when_it_crosses_threshold() {
    use lakesoul_ivm::StateRole;
    use lakesoul_ivm::sum_count_mv_schema_for;

    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    };
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_hidden_src_{suffix}"),
                table_path(&dir, "src"),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_hidden_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&source.schema, &["g".to_string()], Some("v"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let view_id = format!("sum_count_hidden_{suffix}");
    let view = SumCountView::new(
        view_id.clone(),
        source.clone(),
        mv.clone(),
        "g",
        Some("v".to_string()),
    )
    .with_having("sum_v >= 10");

    source
        .append_batch(runtime.client(), batch(&[(1, "g1", 6, "insert")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert!(read_having_rows(&runtime, &mv, "g").await.is_empty());
    assert!(
        runtime
            .metadata()
            .list_states(&view_id)
            .await
            .unwrap()
            .iter()
            .any(|state| state.role == StateRole::SumCountState),
        "the eligible HAVING view must maintain the all-groups accumulator state"
    );

    source
        .append_batch(runtime.client(), batch(&[(2, "g1", 5, "insert")]))
        .await
        .unwrap();
    assert!(runtime.refresh_sum_count(&view).await.unwrap().is_some());
    assert_eq!(
        read_having_rows(&runtime, &mv, "g").await,
        vec![("g1".to_string(), 11.0)]
    );
}

/// Floating-point HAVING sums must use affected-group recomputation instead of
/// the additive accumulator, whose rounded delta can cancel the old sum.
#[test_log::test(tokio::test)]
async fn having_sum_float64_update_keeps_remaining_value() {
    use arrow_array::Float64Array;
    use lakesoul_ivm::sum_count_mv_schema_for;

    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::Float64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let batch = |rows: &[(i64, &str, f64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    };
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_float_src_{suffix}"),
                table_path(&dir, "src"),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_float_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&source.schema, &["g".to_string()], Some("v"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let view = SumCountView::new(
        format!("sum_count_float_{suffix}"),
        source.clone(),
        mv.clone(),
        "g",
        Some("v".to_string()),
    )
    .with_having("sum_v > 0");
    source
        .append_batch(runtime.client(), batch(&[(1, "g1", 1e20, "insert")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    source
        .append_batch(runtime.client(), batch(&[(1, "g1", 1.0, "insert")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        read_having_rows(&runtime, &mv, "g").await,
        vec![("g1".to_string(), 1.0)]
    );
}

/// Unsigned HAVING sums must not plan the accumulator's unary-minus delta.
#[test_log::test(tokio::test)]
async fn having_sum_uint64_update_succeeds() {
    use arrow_array::UInt64Array;
    use lakesoul_ivm::sum_count_mv_schema_for;

    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("v", DataType::UInt64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    let batch = |rows: &[(i64, &str, u64, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    };
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_uint_src_{suffix}"),
                table_path(&dir, "src"),
                schema.clone(),
            )
            .with_primary_keys(vec!["id".to_string()])
            .with_cdc_column("op"),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_uint_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&source.schema, &["g".to_string()], Some("v"))
                    .unwrap(),
            )
            .with_primary_keys(vec!["g".to_string()]),
        )
        .await
        .unwrap();
    let view = SumCountView::new(
        format!("sum_count_uint_{suffix}"),
        source.clone(),
        mv.clone(),
        "g",
        Some("v".to_string()),
    )
    .with_having("sum_v > 0");
    source
        .append_batch(runtime.client(), batch(&[(1, "g1", 10, "insert")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    source
        .append_batch(runtime.client(), batch(&[(1, "g1", 1, "insert")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        read_having_rows(&runtime, &mv, "g").await,
        vec![("g1".to_string(), 1.0)]
    );
}

/// Group keys matching any generated SUM/COUNT aggregate alias must use
/// affected-group recomputation instead of ambiguous generated SQL.  Check
/// both the delta (`d*`) and old-image (`o*`) alias sets against a fresh query.
#[test_log::test(tokio::test)]
async fn having_sum_group_key_matching_generated_aliases_matches_fresh_query() {
    use lakesoul_ivm::sum_count_mv_schema_for;

    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    for (index, alias) in ["dsum", "dcount", "dnonnull", "osum", "ocount", "ononnull"]
        .into_iter()
        .enumerate()
    {
        let dir = tempdir().unwrap();
        let suffix = format!("{}_{}", uuid::Uuid::new_v4().simple(), index);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(alias, DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
            Field::new("op", DataType::Utf8, false),
        ]));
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
        let source = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_alias_src_{suffix}"),
                    table_path(&dir, "src"),
                    schema.clone(),
                )
                .with_primary_keys(vec!["id".to_string()])
                .with_cdc_column("op"),
            )
            .await
            .unwrap();
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_alias_mv_{suffix}"),
                    table_path(&dir, "mv"),
                    sum_count_mv_schema_for(
                        &source.schema,
                        &[alias.to_string()],
                        Some("v"),
                    )
                    .unwrap(),
                )
                .with_primary_keys(vec![alias.to_string()]),
            )
            .await
            .unwrap();
        let view = SumCountView::new(
            format!("sum_count_alias_{suffix}"),
            source.clone(),
            mv.clone(),
            alias,
            Some("v".to_string()),
        )
        .with_having("sum_v > 0");
        source
            .append_batch(runtime.client(), batch(&[(1, 7, 10, "insert")]))
            .await
            .unwrap();
        runtime.refresh_sum_count(&view).await.unwrap().unwrap();
        assert!(
            !runtime
                .metadata()
                .list_states(&view.view_id)
                .await
                .unwrap()
                .iter()
                .any(|state| state.role == lakesoul_ivm::StateRole::SumCountState),
            "alias {alias} must fall back to affected-group recomputation"
        );
        source
            .append_batch(runtime.client(), batch(&[(1, 7, 1, "insert")]))
            .await
            .unwrap();
        runtime.refresh_sum_count(&view).await.unwrap().unwrap();
        let mv_rows = read_having_rows(&runtime, &mv, alias).await;

        let context = SessionContext::new();
        context
            .register_table("src", Arc::new(runtime.table_provider(&source)))
            .unwrap();
        let batches = context
            .sql(&format!(
                "select cast(\"{alias}\" as varchar), cast(sum(v) as double) from src \
                 where \"op\" <> 'delete' group by \"{alias}\" having sum(v) > 0"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut fresh_rows = Vec::new();
        for batch in &batches {
            let keys = arrow::compute::cast(batch.column(0), &DataType::Utf8).unwrap();
            let sums = arrow::compute::cast(batch.column(1), &DataType::Float64).unwrap();
            let keys = keys.as_any().downcast_ref::<StringArray>().unwrap();
            let sums = sums
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                fresh_rows.push((keys.value(row).to_string(), sums.value(row)));
            }
        }
        assert_eq!(mv_rows, vec![("7".to_string(), 1.0)], "alias {alias}");
        assert_eq!(mv_rows, fresh_rows, "alias {alias}");
    }
}
