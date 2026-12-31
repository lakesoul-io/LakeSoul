// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The three-marker CDC contract: `insert` / `update` / `delete`.
//!
//! `update` carries the after image of a change and is simply a newer version
//! of its key (the latest version wins); `delete` retracts the key.  The
//! ingestion represents the before image of an update as a `delete` row, so an
//! append-only source can express "replace the old row" too (the signed
//! aggregation subtracts it).  Any other marker value is a live version.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::memory::MemTable;
use datafusion::prelude::SessionContext;
use lakesoul_ivm::runtime::GroupingSetsView;
use lakesoul_ivm::{
    IVM_GROUP_ROW_COLUMN, IVM_GROUPING_COLUMN, IVM_ROW_KINDS_COLUMN,
    IVM_ROW_NUMBER_COLUMN, IVM_VALUE_COLUMN, IvmRuntime, IvmTable, IvmTableOptions,
    MinMaxKind, MinMaxView, MultiAggView, MultiWindowView, SumCountView, TopKView,
    UnionDistinctView, UnionSource, ValueResultKind, WindowColumn, WindowFunction,
    WindowGroupSpec, WindowView, avg_mv_schema_for, grouping_sets_mv_schema_for,
    multi_agg_mv_schema_for, multi_agg_state_schema_for, multi_window_mv_schema_for,
    sum_count_mv_schema_for, top_k_mv_schema_for, union_distinct_mv_schema_for,
    union_output_schema_for, value_count_mv_schema_for, value_count_state_schema_for,
    window_mv_schema_for,
};
use tempfile::tempdir;

const CHANGE_COLUMN: &str = "op";

fn table_path(dir: &tempfile::TempDir, name: &str) -> String {
    format!("file://{}", dir.path().join(name).display())
}

fn append_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("g", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn append_batch(rows: &[(&str, i64, Option<&str>, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        append_schema(),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap()
}

fn keyed_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("g", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]))
}

fn keyed_batch(rows: &[(i64, &str, i64, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        keyed_schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
        ],
    )
    .unwrap()
}

/// The signed SUM/COUNT state of an append-only CDC source: `delete` rows
/// subtract their contribution, every other marker adds it.
async fn signed_state(
    runtime: &IvmRuntime,
    source: &IvmTable,
) -> HashMap<String, (i64, i64)> {
    let context = SessionContext::new();
    let batches = source.read_current(runtime.client()).await.unwrap();
    let table: Arc<dyn datafusion::catalog::TableProvider> =
        Arc::new(MemTable::try_new(source.schema.clone(), vec![batches]).unwrap());
    context.register_table("src", table).unwrap();
    let frame = context
        .sql(&format!(
            "select g, \
                    sum(case when \"{CHANGE_COLUMN}\" = 'delete' then -amount else amount end) as s, \
                    sum(case when \"{CHANGE_COLUMN}\" = 'delete' then -1 else 1 end) as c \
             from src group by g \
             having sum(case when \"{CHANGE_COLUMN}\" = 'delete' then -1 else 1 end) > 0"
        ))
        .await
        .unwrap();
    let mut state = HashMap::new();
    for batch in frame.collect().await.unwrap() {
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
            state.insert(
                groups.value(row).to_string(),
                (sums.value(row), counts.value(row)),
            );
        }
    }
    state
}

async fn mv_sum_state(
    runtime: &IvmRuntime,
    mv: &IvmTable,
) -> HashMap<String, (i64, i64)> {
    let mut state = HashMap::new();
    for batch in mv.read_current(runtime.client()).await.unwrap() {
        let schema = batch.schema();
        let groups = batch
            .column(schema.index_of("g").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = batch
            .column(schema.index_of("sum_v").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = batch
            .column(schema.index_of("count_v").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let kinds = batch
            .column(schema.index_of(IVM_ROW_KINDS_COLUMN).unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            if kinds.value(row) == "insert" {
                state.insert(
                    groups.value(row).to_string(),
                    (sums.value(row), counts.value(row)),
                );
            }
        }
    }
    state
}

async fn mv_value_state(runtime: &IvmRuntime, mv: &IvmTable) -> HashMap<String, String> {
    let mut state = HashMap::new();
    for batch in mv.read_current(runtime.client()).await.unwrap() {
        let schema = batch.schema();
        let groups = batch
            .column(schema.index_of("g").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let value = batch
            .column(schema.index_of(IVM_VALUE_COLUMN).unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let kinds = batch
            .column(schema.index_of(IVM_ROW_KINDS_COLUMN).unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            if kinds.value(row) == "insert" {
                state.insert(groups.value(row).to_string(), value.value(row).to_string());
            }
        }
    }
    state
}

#[test_log::test(tokio::test)]
async fn append_only_cdc_markers_are_signed() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_upd_src_{suffix}"),
                table_path(&dir, "src"),
                append_schema(),
            )
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let groups = vec!["g".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_upd_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&source.schema, &groups, Some("amount")).unwrap(),
            )
            .with_primary_keys(groups.clone()),
        )
        .await
        .unwrap();
    let view = SumCountView::new_with_group_keys(
        format!("cdc_upd_{suffix}"),
        source.clone(),
        mv.clone(),
        groups.clone(),
        Some("amount".to_string()),
    );
    let distinct_mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_upd_distinct_mv_{suffix}"),
                table_path(&dir, "distinct_mv"),
                value_count_mv_schema_for(
                    &source.schema,
                    &groups,
                    "name",
                    ValueResultKind::Min,
                )
                .unwrap(),
            )
            .with_primary_keys(groups.clone()),
        )
        .await
        .unwrap();
    let distinct_state = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_upd_distinct_state_{suffix}"),
                table_path(&dir, "distinct_state"),
                value_count_state_schema_for(&source.schema, &groups, "name").unwrap(),
            )
            .with_primary_keys(vec!["g".to_string(), "value".to_string()])
            .with_bucket_columns(groups.clone()),
        )
        .await
        .unwrap();
    let distinct_view = MinMaxView::new(
        format!("cdc_upd_distinct_{suffix}"),
        source.clone(),
        distinct_mv.clone(),
        distinct_state,
        "g",
        "name",
        MinMaxKind::Min,
    );

    // Inserts.
    source
        .append_batch(
            runtime.client(),
            append_batch(&[
                ("a", 10, Some("x"), "insert"),
                ("b", 20, Some("y"), "insert"),
            ]),
        )
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    runtime
        .refresh_min_max(&distinct_view)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        signed_state(&runtime, &source).await
    );
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (10, 1)), ("b".to_string(), (20, 1)),])
    );

    // An update: the ingestion writes the before image as `delete` and the
    // after image as `update`, so the signed state moves from 10 to 15 and the
    // distinct value from x to z.
    source
        .append_batch(
            runtime.client(),
            append_batch(&[
                ("a", 10, Some("x"), "delete"),
                ("a", 15, Some("z"), "update"),
            ]),
        )
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    runtime
        .refresh_min_max(&distinct_view)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        signed_state(&runtime, &source).await
    );
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (15, 1)), ("b".to_string(), (20, 1)),])
    );
    assert_eq!(
        mv_value_state(&runtime, &distinct_mv).await,
        HashMap::from([
            ("a".to_string(), "z".to_string()),
            ("b".to_string(), "y".to_string()),
        ])
    );

    // A delete plus another update in one window.
    source
        .append_batch(
            runtime.client(),
            append_batch(&[
                ("b", 20, Some("y"), "delete"),
                ("a", 15, Some("z"), "delete"),
                ("a", 18, Some("w"), "update"),
            ]),
        )
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    runtime
        .refresh_min_max(&distinct_view)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        signed_state(&runtime, &source).await
    );
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (18, 1))])
    );
    assert_eq!(
        mv_value_state(&runtime, &distinct_mv).await,
        HashMap::from([("a".to_string(), "w".to_string())])
    );

    // Rebuilds apply the same signed aggregation.
    runtime.rebuild_sum_count(&view).await.unwrap();
    runtime.rebuild_min_max(&distinct_view).await.unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (18, 1))])
    );
    assert_eq!(
        mv_value_state(&runtime, &distinct_mv).await,
        HashMap::from([("a".to_string(), "w".to_string())])
    );
}

/// A BIGINT AVG over retraction markers: the BIGINT sum of the large values
/// overflows, and a DOUBLE sum would lose the 1 when they are deleted.
#[test_log::test(tokio::test)]
async fn append_only_bigint_avg_does_not_overflow() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_avg_src_{suffix}"),
                table_path(&dir, "src"),
                append_schema(),
            )
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let groups = vec!["g".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_avg_mv_{suffix}"),
                table_path(&dir, "mv"),
                avg_mv_schema_for(&source.schema, &groups, "amount").unwrap(),
            )
            .with_primary_keys(groups.clone()),
        )
        .await
        .unwrap();
    let view = SumCountView::new_with_group_keys(
        format!("cdc_avg_{suffix}"),
        source.clone(),
        mv.clone(),
        groups,
        Some("amount".to_string()),
    )
    .with_average();
    let big = 1i64 << 62;
    for (row, expected) in [
        (("a", big, None, "insert"), big),
        (("a", big, None, "insert"), big),
        (("a", 0, None, "insert"), big / 3 * 2),
        (("a", 0, None, "delete"), big),
        (("a", 1, None, "insert"), big / 3 * 2),
        (("a", big, None, "delete"), big / 2),
        (("a", big, None, "delete"), 1),
    ] {
        source
            .append_batch(runtime.client(), append_batch(&[row]))
            .await
            .unwrap();
        runtime.refresh_sum_count(&view).await.unwrap().unwrap();
        assert_eq!(mv_average(&runtime, &mv).await, expected as f64, "{row:?}");
        runtime.rebuild_sum_count(&view).await.unwrap();
        assert_eq!(mv_average(&runtime, &mv).await, expected as f64, "{row:?}");
    }
}

/// The average of a single-group view.
async fn mv_average(runtime: &IvmRuntime, mv: &IvmTable) -> f64 {
    let context = SessionContext::new();
    context
        .register_table("mv", Arc::new(runtime.table_provider(mv)))
        .unwrap();
    let batches = context
        .sql("select avg_v from mv")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    batches
        .iter()
        .find(|batch| batch.num_rows() == 1)
        .unwrap()
        .column(0)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(0)
}

/// A global SUM/COUNT/AVG over an unkeyed append-only CDC source must read the
/// raw retraction markers on refresh, not a merge-on-read view that hides them.
#[test_log::test(tokio::test)]
async fn global_sum_count_avg_honors_append_only_delete_markers() {
    fn unkeyed_cdc_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("g", DataType::Utf8, false),
            Field::new("amount", DataType::Int64, false),
            Field::new(CHANGE_COLUMN, DataType::Utf8, false),
        ]))
    }

    fn unkeyed_cdc_batch(rows: &[(&str, i64, &str)]) -> RecordBatch {
        RecordBatch::try_new(
            unkeyed_cdc_schema(),
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap()
    }

    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_global_src_{suffix}"),
                table_path(&dir, "src"),
                unkeyed_cdc_schema(),
            )
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let mv = runtime
        .create_table(IvmTableOptions::new(
            format!("ivm_cdc_global_mv_{suffix}"),
            table_path(&dir, "mv"),
            avg_mv_schema_for(&source.schema, &[], "amount").unwrap(),
        ))
        .await
        .unwrap();
    let view = SumCountView::new_with_group_keys(
        format!("cdc_global_{suffix}"),
        source.clone(),
        mv.clone(),
        Vec::new(),
        Some("amount".to_string()),
    )
    .with_average();

    source
        .append_batch(
            runtime.client(),
            unkeyed_cdc_batch(&[("a", 10, "insert"), ("a", 2, "insert")]),
        )
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(mv_average(&runtime, &mv).await, 6.0);

    source
        .append_batch(runtime.client(), unkeyed_cdc_batch(&[("a", 2, "delete")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        mv_average(&runtime, &mv).await,
        10.0,
        "the delete marker must retract the matching amount, not leave both inserts"
    );

    runtime.rebuild_sum_count(&view).await.unwrap();
    assert_eq!(mv_average(&runtime, &mv).await, 10.0);
}

#[test_log::test(tokio::test)]
async fn keyed_update_folds_and_delete_retracts() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_keyed_src_{suffix}"),
                table_path(&dir, "src"),
                keyed_schema(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let groups = vec!["g".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_keyed_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&source.schema, &groups, Some("amount")).unwrap(),
            )
            .with_primary_keys(groups.clone()),
        )
        .await
        .unwrap();
    let view = SumCountView::new_with_group_keys(
        format!("cdc_keyed_{suffix}"),
        source.clone(),
        mv.clone(),
        groups,
        Some("amount".to_string()),
    );

    source
        .append_batch(runtime.client(), keyed_batch(&[(1, "a", 10, "insert")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (10, 1))])
    );

    // A same-key update is one `update` row: merge-on-read keeps the latest
    // version, so no before image is needed.
    source
        .append_batch(runtime.client(), keyed_batch(&[(1, "a", 15, "update")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (15, 1))])
    );

    // A delete retracts the key ...
    source
        .append_batch(runtime.client(), keyed_batch(&[(1, "a", 15, "delete")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert!(mv_sum_state(&runtime, &mv).await.is_empty());

    // ... and a later update resurrects it as a newer version.
    source
        .append_batch(runtime.client(), keyed_batch(&[(1, "a", 20, "update")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (20, 1))])
    );

    runtime.rebuild_sum_count(&view).await.unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (20, 1))])
    );
}

/// The live MV rows as `key: value ...`, sorted.
async fn alias_rows(
    runtime: &IvmRuntime,
    mv: &IvmTable,
    key: &str,
    columns: &[&str],
) -> Vec<String> {
    let mut rows = Vec::new();
    for batch in mv.read_current(runtime.client()).await.unwrap() {
        let text = |name: &str| batch[name].as_any().downcast_ref::<StringArray>();
        let keys = text(key).unwrap();
        let kinds = text(IVM_ROW_KINDS_COLUMN).unwrap();
        for row in (0..batch.num_rows()).filter(|row| kinds.value(*row) == "insert") {
            let mut line = format!("{}:", keys.value(row));
            for column in columns {
                let values = batch[*column].as_any().downcast_ref::<Int64Array>();
                line.push_str(&format!(" {}", values.unwrap().value(row)));
            }
            rows.push(line);
        }
    }
    rows.sort_unstable();
    rows
}

/// Refresh twice and rebuild a SUM/COUNT, a MIN and a UNION view with a column
/// named `key`, and refresh a multi-aggregate view from its state. The primary
/// key of a keyed source is named `id`.
/// Returns the steps that failed or left wrong rows.
async fn alias_failures(
    runtime: &IvmRuntime,
    id: &str,
    key: &str,
    keyed: bool,
) -> Vec<String> {
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new(id, DataType::Int64, false),
        Field::new(key, DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let groups = vec![key.to_string()];
    let source_keys = if keyed {
        vec![id.to_string()]
    } else {
        Vec::new()
    };
    let options = |name: &str, schema: SchemaRef, primary_keys: Vec<String>| {
        IvmTableOptions::new(
            format!("ivm_alias_{name}_{suffix}"),
            table_path(&dir, name),
            schema,
        )
        .with_primary_keys(primary_keys)
    };
    let source = runtime
        .create_table(
            options("src", schema.clone(), source_keys.clone())
                .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let other_source = runtime
        .create_table(
            options("src2", schema.clone(), source_keys).with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let sum_schema = sum_count_mv_schema_for(&schema, &groups, Some("amount")).unwrap();
    let sum_mv = runtime
        .create_table(options("sum", sum_schema, groups.clone()))
        .await
        .unwrap();
    let min_schema =
        value_count_mv_schema_for(&schema, &groups, "amount", ValueResultKind::Min)
            .unwrap();
    let min_mv = runtime
        .create_table(options("min", min_schema, groups.clone()))
        .await
        .unwrap();
    let state_schema = value_count_state_schema_for(&schema, &groups, "amount").unwrap();
    let state_keys = vec![key.to_string(), IVM_VALUE_COLUMN.to_string()];
    let state = runtime
        .create_table(
            options("state", state_schema, state_keys)
                .with_bucket_columns(groups.clone()),
        )
        .await
        .unwrap();
    let sum_view = SumCountView::new_with_group_keys(
        format!("alias_sum_{suffix}"),
        source.clone(),
        sum_mv.clone(),
        groups.clone(),
        Some("amount".to_string()),
    );
    let min_view = MinMaxView::new_with_group_keys(
        format!("alias_min_{suffix}"),
        source.clone(),
        min_mv.clone(),
        state,
        groups.clone(),
        "amount",
        MinMaxKind::Min,
    );
    let union_columns = vec![key.to_string(), "amount".to_string()];
    let union_schema = union_distinct_mv_schema_for(
        &union_output_schema_for(&schema, &union_columns, &[]).unwrap(),
    );
    let union_mv = runtime
        .create_table(options("union", union_schema, union_columns.clone()))
        .await
        .unwrap();
    let union_view = UnionDistinctView::new(
        format!("alias_union_{suffix}"),
        [&source, &other_source]
            .map(|table| {
                UnionSource::new(table.clone())
                    .with_projection(union_columns.clone(), Vec::new())
            })
            .to_vec(),
        union_mv.clone(),
    );
    // A result column may be called `rows`, like the count of the changed rows.
    let total = if key == "d_rows" { "rows" } else { "total" };
    let totals = [(total.to_string(), DataType::Int64)];
    let multi_schema = multi_agg_mv_schema_for(&schema, &groups, &[], &totals).unwrap();
    let multi_mv = runtime
        .create_table(options("multi", multi_schema, groups.clone()))
        .await
        .unwrap();
    let multi_state_schema =
        multi_agg_state_schema_for(&schema, &groups, &totals).unwrap();
    let group_row = vec![IVM_GROUP_ROW_COLUMN.to_string()];
    let multi_state = runtime
        .create_table(
            options("multi_state", multi_state_schema, group_row.clone())
                .with_bucket_columns(group_row),
        )
        .await
        .unwrap();
    let multi_view = MultiAggView::new(
        format!("alias_multi_{suffix}"),
        source.clone(),
        multi_mv.clone(),
        groups,
        vec![(
            "SUM(amount)".to_string(),
            total.to_string(),
            DataType::Int64,
        )],
    );

    let batch = |rows: &[(i64, &str, i64, &str)]| {
        RecordBatch::try_new(schema.clone(), keyed_batch(rows).columns().to_vec())
            .unwrap()
    };
    other_source
        .append_batch(runtime.client(), batch(&[(9, "b", 20, "insert")]))
        .await
        .unwrap();
    let first = vec![(1, "a", 10, "insert"), (2, "b", 20, "insert")];
    let mut second = vec![(1, "a", 15, "update"), (3, "b", 5, "insert")];
    if !keyed {
        // Without a primary key, the ingestion retracts the old row itself.
        second.insert(0, (1, "a", 10, "delete"));
    }
    let mut failures = Vec::new();
    for (step, rows) in [
        ("first refresh", first),
        ("refresh", second),
        ("rebuild", Vec::new()),
    ] {
        let rebuild = rows.is_empty();
        if !rebuild {
            source
                .append_batch(runtime.client(), batch(&rows))
                .await
                .unwrap();
        }
        let (sum, min, union) = if rebuild {
            (
                runtime.rebuild_sum_count(&sum_view).await.map(Some),
                runtime.rebuild_min_max(&min_view).await.map(Some),
                runtime.rebuild_union_distinct(&union_view).await.map(Some),
            )
        } else {
            (
                runtime.refresh_sum_count(&sum_view).await,
                runtime.refresh_min_max(&min_view).await,
                runtime.refresh_union_distinct(&union_view).await,
            )
        };
        let expected: [&[&str]; 4] = if step == "first refresh" {
            [
                &["a: 10 1", "b: 20 1"],
                &["a: 10", "b: 20"],
                &["a: 10 1", "b: 20 2"],
                &["a: 10", "b: 20"],
            ]
        } else {
            [
                &["a: 15 1", "b: 25 2"],
                &["a: 15", "b: 5"],
                &["a: 15 1", "b: 20 2", "b: 5 1"],
                &["a: 15", "b: 25"],
            ]
        };
        let mut views = vec![
            ("SUM", sum, &sum_mv, vec!["sum_v", "count_v"], expected[0]),
            ("MIN", min, &min_mv, vec![IVM_VALUE_COLUMN], expected[1]),
            (
                "UNION",
                union,
                &union_mv,
                vec!["amount", "count_v"],
                expected[2],
            ),
        ];
        // The state path needs a keyed source, and a rebuild does not use it.
        if keyed && !rebuild {
            let multi = runtime
                .refresh_multi_agg_state(&multi_view, &multi_state)
                .await;
            views.push(("MultiAgg", multi, &multi_mv, vec![total], expected[3]));
        }
        for (view, result, mv, columns, expected) in views {
            let case = format!("{id}, {key}, keyed source {keyed}, {view} {step}");
            let rows = alias_rows(runtime, mv, key, &columns).await;
            if let Err(error) = result {
                failures.push(format!("{case}: {error}"));
            } else if rows != expected {
                failures.push(format!("{case}: {rows:?} instead of {expected:?}"));
            }
        }
    }
    failures
}

/// Refresh the views that need a keyed source, with a primary key named `id`
/// and a group or partition key named `key`.
/// Returns the steps that failed or left wrong rows.
async fn keyed_view_failures(runtime: &IvmRuntime, id: &str, key: &str) -> Vec<String> {
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new(id, DataType::Int64, false),
        Field::new(key, DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new(CHANGE_COLUMN, DataType::Utf8, false),
    ]));
    let ids = vec![id.to_string()];
    let groups = vec![key.to_string()];
    let create = async |name: &str, schema: SchemaRef, primary_keys: &[String]| {
        let options = IvmTableOptions::new(
            format!("ivm_keyed_{name}_{suffix}"),
            table_path(&dir, name),
            schema,
        )
        .with_primary_keys(primary_keys.to_vec());
        let options = if name == "src" {
            options.with_cdc_column(CHANGE_COLUMN)
        } else {
            options
        };
        runtime.create_table(options).await.unwrap()
    };
    let source = create("src", schema.clone(), &ids).await;
    let amount = Some("amount".to_string());

    let having_schema =
        sum_count_mv_schema_for(&schema, &groups, amount.as_deref()).unwrap();
    let having_mv = create("having", having_schema, &groups).await;
    let having_view = SumCountView::new_with_group_keys(
        format!("keyed_having_{suffix}"),
        source.clone(),
        having_mv.clone(),
        groups.clone(),
        amount.clone(),
    )
    .with_having("sum_v > 0");

    let sets_schema = grouping_sets_mv_schema_for(
        &schema,
        &groups,
        &[],
        amount.as_deref(),
        None,
        false,
        &[],
        &[],
    )
    .unwrap();
    let sets_keys = vec![IVM_GROUPING_COLUMN.to_string(), key.to_string()];
    let sets_mv = create("sets", sets_schema, &sets_keys).await;
    let sets_view = GroupingSetsView::new(
        format!("keyed_sets_{suffix}"),
        source.clone(),
        sets_mv.clone(),
        groups.clone(),
        vec![vec![0]],
        amount,
    );

    let window_schema = window_mv_schema_for(&schema, &groups, &ids).unwrap();
    let window_keys = vec![key.to_string(), id.to_string()];
    let window_mv = create("window", window_schema, &window_keys).await;
    let window_view = WindowView::new(
        format!("keyed_window_{suffix}"),
        source.clone(),
        window_mv.clone(),
        groups.clone(),
        ids.clone(),
    );

    let windows = vec![WindowGroupSpec {
        partition_keys: groups.clone(),
        order_keys: ids.clone(),
        order_by: Vec::new(),
        columns: vec![WindowColumn::new(WindowFunction::RowNumber)],
    }];
    let multi_schema = multi_window_mv_schema_for(&schema, &ids, &windows).unwrap();
    let multi_mv = create("multi_window", multi_schema, &ids).await;
    let multi_view = MultiWindowView::new(
        format!("keyed_multi_window_{suffix}"),
        source.clone(),
        multi_mv.clone(),
        windows,
    );

    let top_columns = vec![id.to_string(), key.to_string(), "amount".to_string()];
    let top_schema = top_k_mv_schema_for(&schema, &ids, &top_columns).unwrap();
    let top_mv = create("top", top_schema, &ids).await;
    let top_view = TopKView::new(
        format!("keyed_top_{suffix}"),
        source.clone(),
        top_mv.clone(),
        groups,
        vec!["amount".to_string()],
        1,
    )
    .with_output_columns(top_columns);

    let sums = ["sum_v", "count_v"];
    let numbers = [IVM_ROW_NUMBER_COLUMN];
    let mut failures = Vec::new();
    let steps = [
        vec![(1, "a", 10, "insert"), (2, "b", 20, "insert")],
        vec![(1, "a", 15, "update"), (3, "b", 5, "insert")],
    ];
    for (step, rows) in steps.iter().enumerate() {
        let columns = keyed_batch(rows).columns().to_vec();
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        source.append_batch(runtime.client(), batch).await.unwrap();
        let having = runtime.refresh_sum_count(&having_view).await;
        let sets = runtime.refresh_grouping_sets(&sets_view).await;
        let window = runtime.refresh_window(&window_view).await;
        let multi = runtime.refresh_multi_window(&multi_view).await;
        let top = runtime.refresh_top_k(&top_view).await;
        let expected: [&[&str]; 3] = if step == 0 {
            [
                &["a: 10 1", "b: 20 1"],
                &["a: 1", "b: 1"],
                &["a: 10", "b: 20"],
            ]
        } else {
            [
                &["a: 15 1", "b: 25 2"],
                &["a: 1", "b: 1", "b: 2"],
                &["a: 15", "b: 5"],
            ]
        };
        for (view, result, mv, columns, expected) in [
            ("HAVING", having, &having_mv, &sums[..], expected[0]),
            ("GROUPING SETS", sets, &sets_mv, &sums[..], expected[0]),
            ("window", window, &window_mv, &numbers[..], expected[1]),
            ("multi window", multi, &multi_mv, &numbers[..], expected[1]),
            ("top-k", top, &top_mv, &["amount"][..], expected[2]),
        ] {
            let case = format!("primary key {id}, group {key}, {view} refresh {step}");
            let rows = alias_rows(runtime, mv, key, columns).await;
            if let Err(error) = result {
                failures.push(format!("{case}: {error}"));
            } else if rows != expected {
                failures.push(format!("{case}: {rows:?} instead of {expected:?}"));
            }
        }
    }
    failures
}

/// A column may have the name of a table in the generated SQL.
#[test_log::test(tokio::test)]
async fn columns_may_be_named_like_internal_tables() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let mut failures = Vec::new();
    for name in [
        "s",
        "p",
        "c",
        "m",
        "o",
        "mv",
        "src",
        "old0",
        "agg",
        "active",
        "state_now",
        "recomputed",
    ] {
        for [id, key] in [["id", name], [name, "g"]] {
            failures.extend(alias_failures(&runtime, id, key, true).await);
            failures.extend(keyed_view_failures(&runtime, id, key).await);
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A group key may have the name of a column that the generated SQL computes.
#[test_log::test(tokio::test)]
async fn group_keys_may_be_named_like_internal_aliases() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let mut failures = Vec::new();
    for key in [
        "dsum",
        "dcount",
        "nonnull",
        "dnonnull",
        "osum",
        "ocount",
        "new_sum",
        "n_nonnull",
        "s_epoch",
        "new_c",
        "n_count",
        "d_rows",
        "d_total",
    ] {
        for keyed in [false, true] {
            failures.extend(alias_failures(&runtime, "id", key, keyed).await);
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The keyed CDC contract corners: the latest version wins for every marker
/// mix, a key change is a delete of the old key plus an update/insert of the
/// new one, and a value outside the contract is a live version.
#[test_log::test(tokio::test)]
async fn keyed_cdc_contract_corners() {
    let runtime = IvmRuntime::from_env().await.unwrap();
    runtime.init_schema().await.unwrap();
    let dir = tempdir().unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let source = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_corner_src_{suffix}"),
                table_path(&dir, "src"),
                keyed_schema(),
            )
            .with_primary_keys(vec!["k".to_string()])
            .with_cdc_column(CHANGE_COLUMN),
        )
        .await
        .unwrap();
    let groups = vec!["g".to_string()];
    let mv = runtime
        .create_table(
            IvmTableOptions::new(
                format!("ivm_cdc_corner_mv_{suffix}"),
                table_path(&dir, "mv"),
                sum_count_mv_schema_for(&source.schema, &groups, Some("amount")).unwrap(),
            )
            .with_primary_keys(groups.clone()),
        )
        .await
        .unwrap();
    let view = SumCountView::new_with_group_keys(
        format!("cdc_corner_{suffix}"),
        source.clone(),
        mv.clone(),
        groups,
        Some("amount".to_string()),
    );

    // An insert followed by an update: the newer version wins.
    source
        .append_batch(runtime.client(), keyed_batch(&[(1, "a", 10, "insert")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    source
        .append_batch(runtime.client(), keyed_batch(&[(1, "a", 30, "update")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (30, 1))])
    );
    runtime.rebuild_sum_count(&view).await.unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("a".to_string(), (30, 1))])
    );

    // An update followed by a delete: the delete is the latest version, so
    // the row is retracted, and a rebuild agrees.
    source
        .append_batch(runtime.client(), keyed_batch(&[(1, "a", 30, "delete")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert!(mv_sum_state(&runtime, &mv).await.is_empty());
    runtime.rebuild_sum_count(&view).await.unwrap();
    assert!(mv_sum_state(&runtime, &mv).await.is_empty());

    // A primary key change is a delete of the old key plus an update of the
    // new one; both markers in one window fold to the new row.
    source
        .append_batch(runtime.client(), keyed_batch(&[(2, "b", 40, "insert")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("b".to_string(), (40, 1))])
    );
    source
        .append_batch(
            runtime.client(),
            keyed_batch(&[(2, "b", 40, "delete"), (3, "b", 45, "update")]),
        )
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("b".to_string(), (45, 1))])
    );

    // Duplicate live versions for one key: merge-on-read keeps the latest
    // (the writer keeps the input order for a key).
    source
        .append_batch(
            runtime.client(),
            keyed_batch(&[(3, "b", 45, "insert"), (3, "b", 50, "update")]),
        )
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("b".to_string(), (50, 1))])
    );
    runtime.rebuild_sum_count(&view).await.unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("b".to_string(), (50, 1))])
    );

    // Only `insert`, `update` and `delete` are contract values; any other
    // value is a live version (latest wins) — pin it.
    source
        .append_batch(runtime.client(), keyed_batch(&[(3, "b", 50, "upsert")]))
        .await
        .unwrap();
    runtime.refresh_sum_count(&view).await.unwrap().unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("b".to_string(), (50, 1))])
    );
    runtime.rebuild_sum_count(&view).await.unwrap();
    assert_eq!(
        mv_sum_state(&runtime, &mv).await,
        HashMap::from([("b".to_string(), (50, 1))])
    );
}
