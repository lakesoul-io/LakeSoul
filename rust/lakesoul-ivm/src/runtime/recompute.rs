// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The recomputed aggregate views: variance/median/bool/approx/string/array/
//! computed aggregates and the mixed-kind statements, all rebuilt from the
//! affected groups.

use super::*;

use arrow::array::{ArrayRef, Int64Array, StringArray};
use datafusion::common::{Column, ScalarValue};
use datafusion::prelude::{col, lit};
use datafusion::sql::unparser::Unparser;

use crate::metadata::{PartitionVersion, StateRole};
use crate::table::{
    IvmTableOptions, create_ivm_table, keyed_state_file_format,
    state_range_partition_columns,
};
use datafusion::error::{DataFusionError, Result as DataFusionResult};

/// The internal state schema for a multi-aggregate view: the Arrow row
/// encoding of the group keys as a binary primary key, the group keys as
/// payload, one accumulator per aggregate, the row count, and the bookkeeping
/// columns.
pub fn multi_agg_state_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    columns: &[(String, DataType)],
) -> Result<SchemaRef> {
    let mut fields: Vec<Arc<Field>> = vec![Arc::new(Field::new(
        IVM_GROUP_ROW_COLUMN,
        DataType::Binary,
        false,
    ))];
    fields.extend(group_key_fields(source_schema, group_keys, &[])?);
    for (name, data_type) in columns {
        fields.push(Arc::new(Field::new(name.clone(), data_type.clone(), true)));
    }
    fields.push(Arc::new(Field::new(
        IVM_ROW_COUNT_COLUMN,
        DataType::Int64,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// One aggregate of a multi-aggregate view in the partial-state plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MultiAggPartialKind {
    /// A `SUM` over raw rows; the partial is a sum and merges with `SUM`.
    Sum,
    /// A `COUNT`; the partial is a count and merges with `SUM`.
    Count,
    /// A `MIN`; the partial is a min and merges with `MIN`.
    Min,
    /// A `MAX`; the partial is a max and merges with `MAX`.
    Max,
    /// A scalar expression over the group keys; it needs no partial column
    /// and is re-evaluated when the partials are merged.
    Scalar,
}

/// One column of the partial-state plan.
#[derive(Debug, Clone)]
pub(crate) struct MultiAggPartialColumn {
    /// How the partial is accumulated and merged.
    pub kind: MultiAggPartialKind,
    /// The MV output column.
    pub output: String,
    /// The partial-state column (absent for a scalar).
    pub partial: Option<String>,
    /// The partial column's Arrow type (absent for a scalar).
    pub data_type: Option<DataType>,
    /// The original rendered call (used by a scalar merge).
    pub call: String,
}

/// The decomposable-aggregate plan of a multi-aggregate view.
///
/// Only a view whose aggregates can be split by source partition and merged
/// back is eligible: `SUM`, `COUNT`, `MIN`, `MAX` and scalar expressions over
/// the group keys.  Everything else (`AVG`, `DISTINCT`, `ARRAY_AGG`, ...)
/// keeps the row-level full-read path.
#[derive(Debug, Clone)]
pub(crate) struct MultiAggPartialPlan {
    /// One entry per view aggregate, in output order.
    pub columns: Vec<MultiAggPartialColumn>,
}

impl MultiAggPartialPlan {
    /// The partial-state columns with their types.
    pub(crate) fn partial_columns(&self) -> Vec<(&str, DataType)> {
        self.columns
            .iter()
            .filter_map(|column| {
                Some((column.partial.as_deref()?, column.data_type.clone()?))
            })
            .collect()
    }

    /// The `select` entries that compute each partial from a row-state frame.
    pub(crate) fn partial_select(&self) -> Vec<String> {
        self.columns
            .iter()
            .filter_map(|column| {
                let partial = column.partial.as_deref()?;
                let inner = call_inner(&column.call)?;
                let function = match column.kind {
                    MultiAggPartialKind::Sum => "sum",
                    MultiAggPartialKind::Count => "count",
                    MultiAggPartialKind::Min => "min",
                    MultiAggPartialKind::Max => "max",
                    MultiAggPartialKind::Scalar => return None,
                };
                Some(format!("{function}({inner}) as {}", quote_ident(partial)))
            })
            .collect()
    }

    /// The expression that merges one partial column back into the MV value.
    pub(crate) fn merge_call(&self, column: &MultiAggPartialColumn) -> String {
        match column.kind {
            MultiAggPartialKind::Sum | MultiAggPartialKind::Count => {
                format!(
                    "sum({})",
                    quote_ident(column.partial.as_deref().unwrap_or_default())
                )
            }
            MultiAggPartialKind::Min => {
                format!(
                    "min({})",
                    quote_ident(column.partial.as_deref().unwrap_or_default())
                )
            }
            MultiAggPartialKind::Max => {
                format!(
                    "max({})",
                    quote_ident(column.partial.as_deref().unwrap_or_default())
                )
            }
            MultiAggPartialKind::Scalar => column.call.clone(),
        }
    }
}

/// Whether a stored partial state still has the layout the current plan
/// expects.  A state written by an older definition is ignored (the refresh
/// falls back to the full row-state read) until the next analysis recreates
/// it.
fn multi_agg_partial_state_matches(
    partial: &IvmTable,
    state: &IvmTable,
    plan: &MultiAggPartialPlan,
    group_keys: &[String],
) -> bool {
    let mut keys = group_keys.to_vec();
    for column in &state.range_partition_columns {
        if !keys.contains(column) {
            keys.push(column.clone());
        }
    }
    if partial.primary_keys != keys
        || partial.range_partition_columns != state.range_partition_columns
        || partial.bucket_columns != group_keys
    {
        return false;
    }
    let mut expected = Vec::new();
    for column in &keys {
        let Ok(field) = state.schema.field_with_name(column) else {
            return false;
        };
        expected.push((field.name().clone(), field.data_type().clone()));
    }
    expected.extend(
        plan.partial_columns()
            .into_iter()
            .map(|(column, data_type)| (column.to_string(), data_type)),
    );
    expected.push((IVM_ROW_KINDS_COLUMN.to_string(), DataType::Utf8));
    expected.push((IVM_EPOCH_COLUMN.to_string(), DataType::Int64));
    expected.len() == partial.schema.fields().len()
        && expected.iter().zip(partial.schema.fields()).all(
            |((name, data_type), field)| {
                field.name() == name && field.data_type() == data_type
            },
        )
}

/// The inside of a rendered aggregate call (`sum(x)` -> `x`).
fn call_inner(call: &str) -> Option<&str> {
    let call = call.trim();
    let open = call.find('(')?;
    let close = call.rfind(')')?;
    (close == call.len() - 1 && close > open).then(|| &call[open + 1..close])
}

/// The rendered argument of the SUM measure with this output column.
fn sum_measure_inner<'a>(
    measures: &'a [(String, String, DataType)],
    output: &str,
) -> Option<&'a str> {
    measures
        .iter()
        .find(|(_, column, _)| column == output)
        .map(|(inner, _, _)| inner.as_str())
}

/// The signed non-NULL count contribution of one SUM measure.
fn sum_count_contribution(inner: &str, weight: &str, count_column: &str) -> String {
    // Inverted CASE keeps this structurally distinct from the AVG hidden
    // count over the same argument, which DataFusion would otherwise
    // canonicalize to one aggregate output.
    format!(
        "cast(coalesce(sum(case when {inner} is null then cast(0 as bigint) else cast({weight} as bigint) end), 0) as bigint) as __ivm_d_{count_column}"
    )
}

/// Build the partial-state plan of a multi-aggregate view, or `None` when an
/// aggregate is not decomposable.
pub(crate) fn multi_agg_partial_plan(
    group_keys: &[String],
    aggregates: &[(String, String, DataType)],
    source_schema: &Schema,
) -> Result<Option<MultiAggPartialPlan>> {
    let context = refresh_session_local();
    let df_schema = DFSchema::try_from(source_schema.clone())
        .map_err(|error| report!("invalid source schema: {error}"))?;
    let mut columns = Vec::with_capacity(aggregates.len());
    let mut has_partial = false;
    for (index, (call, output, _result)) in aggregates.iter().enumerate() {
        let call = call.trim();
        let Some(open) = call.find('(') else {
            return Ok(None);
        };
        let Some(close) = call.rfind(')') else {
            return Ok(None);
        };
        if close != call.len() - 1 || close <= open {
            return Ok(None);
        }
        let name = call[..open].trim().to_ascii_lowercase();
        let inner = call[open + 1..close].trim();
        if inner.is_empty() || inner.to_ascii_uppercase().contains("DISTINCT") {
            return Ok(None);
        }
        let kind = match name.as_str() {
            "sum" => MultiAggPartialKind::Sum,
            "count" => MultiAggPartialKind::Count,
            "min" => MultiAggPartialKind::Min,
            "max" => MultiAggPartialKind::Max,
            _ => MultiAggPartialKind::Scalar,
        };
        if kind == MultiAggPartialKind::Scalar {
            // A scalar must only reference the group keys; otherwise it is
            // not constant within a group.  An aggregate or window function
            // is not decomposable here.
            let Ok(expression) = context.state().create_logical_expr(call, &df_schema)
            else {
                return Ok(None);
            };
            let mut has_aggregate = false;
            let mut column_refs = HashSet::new();
            expression
                .apply(|node| {
                    match node {
                        datafusion::prelude::Expr::AggregateFunction(_)
                        | datafusion::prelude::Expr::WindowFunction(_) => {
                            has_aggregate = true;
                        }
                        datafusion::prelude::Expr::Column(column) => {
                            column_refs.insert(column.name.clone());
                        }
                        _ => {}
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .map_err(|_| report!("invalid aggregate expression {call:?}"))?;
            if has_aggregate
                || column_refs
                    .iter()
                    .any(|column| !group_keys.contains(column))
            {
                return Ok(None);
            }
            columns.push(MultiAggPartialColumn {
                kind,
                output: output.clone(),
                partial: None,
                data_type: None,
                call: call.to_string(),
            });
            continue;
        }
        let partial = format!("__ivm_partial_{index}");
        let partial_call = format!("{name}({inner})");
        let Ok((data_type, _)) = expression_type(source_schema, &partial_call) else {
            return Ok(None);
        };
        columns.push(MultiAggPartialColumn {
            kind,
            output: output.clone(),
            partial: Some(partial),
            data_type: Some(data_type),
            call: call.to_string(),
        });
        has_partial = true;
    }
    if !has_partial {
        return Ok(None);
    }
    Ok(Some(MultiAggPartialPlan { columns }))
}

/// The schema of the row-level state of a multi-aggregate view.
///
/// It carries the source columns the view reads (group keys, aggregate and
/// filter inputs, and the source primary keys) plus its own row kind and
/// epoch.  The state primary key is the group keys followed by the source
/// primary keys, so a group lookup is a PK prefix lookup and a source-key
/// update is an exact PK upsert.
pub fn multi_agg_rows_state_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
) -> Result<SchemaRef> {
    let key_fields = super::group_key_fields(source_schema, group_keys, group_exprs)?;
    let mut fields = source_schema
        .fields()
        .iter()
        .map(|field| {
            Arc::new(Field::new(
                field.name(),
                field.data_type().clone(),
                field.is_nullable(),
            ))
        })
        .collect::<Vec<_>>();
    for (key, key_field) in group_keys.iter().zip(&key_fields) {
        match source_schema.field_with_name(key) {
            Ok(existing) => {
                if existing.data_type() != key_field.data_type() {
                    return Err(report!(
                        "computed group key {key} has a different type than the source column"
                    ));
                }
                let computed = group_exprs
                    .iter()
                    .zip(group_keys)
                    .find(|(_, name)| *name == key)
                    .is_some_and(|(expr, _)| !expr.is_empty() && expr != key);
                if computed {
                    return Err(report!(
                        "computed group key {key} would overwrite a source column"
                    ));
                }
            }
            Err(_) => fields.push(Arc::new(Field::new(
                key,
                key_field.data_type().clone(),
                key_field.is_nullable(),
            ))),
        }
    }
    if source_schema.field_with_name(IVM_ROW_KINDS_COLUMN).is_err() {
        fields.push(Arc::new(Field::new(
            IVM_ROW_KINDS_COLUMN,
            DataType::Utf8,
            false,
        )));
    }
    if source_schema.field_with_name(IVM_EPOCH_COLUMN).is_err() {
        fields.push(Arc::new(Field::new(
            IVM_EPOCH_COLUMN,
            DataType::Int64,
            false,
        )));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// The schema of a [`ViewSpec::MultiAgg`] materialized view: the group keys,
/// one nullable column per aggregate, the row kind and the epoch.
pub fn multi_agg_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    columns: &[(String, DataType)],
) -> Result<SchemaRef> {
    if columns.is_empty() {
        return Err(report!(
            "a multi-aggregate view needs at least one aggregate"
        ));
    }
    let mut fields = if group_keys.is_empty() && group_exprs.is_empty() {
        Vec::new()
    } else {
        group_key_fields(source_schema, group_keys, group_exprs)?
    };
    for (name, data_type) in columns {
        fields.push(Arc::new(Field::new(name.clone(), data_type.clone(), true)));
    }
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// Hidden MV-state column prefix of a 0/1 indicator count.
pub(crate) const IVM_INDICATOR_COUNT_PREFIX: &str = "__ivm_cnt_";

/// Synthetic group key of a global (no `GROUP BY`) MV-as-state view: the
/// single accumulator row is keyed by this constant so the keyed state merge
/// treats it like any other group.
pub(crate) const IVM_GLOBAL_GROUP_COLUMN: &str = "__ivm_global";

/// A `MIN`/`MAX` over a 0/1 indicator carried as a hidden count in the MV
/// state.  `max(case ... then 1 else 0 end)` is 1 exactly when the count of
/// matching rows is positive, and `min` is 1 when every group row matches;
/// both are therefore exact under deletes without keeping the group rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MvStateIndicator {
    /// The rendered 0/1 expression the hidden count sums.
    pub condition: String,
    /// The MV output column.
    pub output: String,
    /// The hidden per-group count of matching rows.
    pub count_column: String,
    /// Whether the visible value is the minimum or the maximum.
    pub kind: MinMaxKind,
}

/// An `AVG` accumulator carried by hidden sum/count columns in the MV state.
/// The visible average is `sum / count` of the merged accumulators, which is
/// exact for decimal inputs the same way DataFusion finalizes its decimal
/// average accumulator.
#[derive(Debug, Clone)]
pub(crate) struct MvStateAverage {
    /// The rendered argument expression.
    pub inner: String,
    /// The MV output column.
    pub output: String,
    /// The hidden column holding the running sum.
    pub sum_column: String,
    /// Accumulator type of the hidden sum column.
    pub sum_type: DataType,
    /// The hidden column holding the non-null count.
    pub count_column: String,
}

/// The hidden non-NULL count of one `SUM` measure's argument.  A live group
/// with rows but no non-NULL inputs to a SUM yields NULL, not the coalesced
/// accumulator zero; a genuine sum of zero has count > 0 and stays 0.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MvStateSumCount {
    /// The visible `SUM` output column.
    pub output: String,
    /// The hidden non-NULL count column.
    pub count_column: String,
}

/// The compact accumulator layout of a multi-aggregate view when its MV is
/// also the state table.
#[derive(Debug, Clone)]
pub(crate) struct MvStatePlan {
    /// `(input expression, MV column, type)` for each SUM/COUNT accumulator.
    pub measures: Vec<(String, String, DataType)>,
    /// `(rendered expression, MV column, type)` for each scalar over the
    /// group keys; carried through the state instead of summed.
    pub scalars: Vec<(String, String, DataType)>,
    /// `MIN`/`MAX` of a 0/1 indicator, carried by a hidden count.
    pub indicators: Vec<MvStateIndicator>,
    /// `AVG` accumulators, carried by hidden sum/count columns.
    pub averages: Vec<MvStateAverage>,
    /// Measure columns that are `COUNT`s (always 0 over an empty set).
    pub count_columns: Vec<String>,
    /// Hidden non-NULL counts for `SUM` measures.
    pub sum_counts: Vec<MvStateSumCount>,
}

impl MvStatePlan {
    /// The hidden MV columns the state merge maintains.
    pub(crate) fn hidden_columns(&self) -> Vec<(String, DataType)> {
        let mut columns = self
            .indicators
            .iter()
            .map(|indicator| (indicator.count_column.clone(), DataType::Int64))
            .collect::<Vec<_>>();
        for sum_count in &self.sum_counts {
            columns.push((sum_count.count_column.clone(), DataType::Int64));
        }
        for average in &self.averages {
            columns.push((average.sum_column.clone(), average.sum_type.clone()));
            columns.push((average.count_column.clone(), DataType::Int64));
        }
        columns
    }
}

/// The integer value of a literal expression.
fn integer_literal(expression: &Expr) -> Option<i64> {
    let Expr::Literal(value, _) = expression else {
        return None;
    };
    match value {
        ScalarValue::Int8(Some(value)) => Some(i64::from(*value)),
        ScalarValue::Int16(Some(value)) => Some(i64::from(*value)),
        ScalarValue::Int32(Some(value)) => Some(i64::from(*value)),
        ScalarValue::Int64(Some(value)) => Some(*value),
        ScalarValue::UInt8(Some(value)) => Some(i64::from(*value)),
        ScalarValue::UInt16(Some(value)) => Some(i64::from(*value)),
        ScalarValue::UInt32(Some(value)) => Some(i64::from(*value)),
        ScalarValue::UInt64(Some(value)) => i64::try_from(*value).ok(),
        _ => None,
    }
}

/// Classify a `MIN`/`MAX` call as one over a 0/1 `CASE` expression, which a
/// per-group count maintains exactly.
fn mv_state_indicator(
    context: &SessionContext,
    df_schema: &DFSchema,
    call: &str,
    output: &str,
) -> Option<MvStateIndicator> {
    let expression = context.state().create_logical_expr(call, df_schema).ok()?;
    let Expr::AggregateFunction(aggregate) = expression else {
        return None;
    };
    let kind = match aggregate.func.name().to_ascii_lowercase().as_str() {
        "max" => MinMaxKind::Max,
        "min" => MinMaxKind::Min,
        _ => return None,
    };
    if aggregate.params.distinct
        || aggregate.params.filter.is_some()
        || !aggregate.params.order_by.is_empty()
        || aggregate.params.args.len() != 1
    {
        return None;
    }
    let Expr::Case(case) = &aggregate.params.args[0] else {
        return None;
    };
    if case.expr.is_some() || case.when_then_expr.is_empty() {
        return None;
    }
    if case
        .when_then_expr
        .iter()
        .any(|(_, then_expr)| integer_literal(then_expr) != Some(1))
    {
        return None;
    }
    let else_expr = case.else_expr.as_deref()?;
    if integer_literal(else_expr) != Some(0) {
        return None;
    }
    Some(MvStateIndicator {
        condition: call_inner(call)?.trim().to_string(),
        output: output.to_string(),
        count_column: format!("{IVM_INDICATOR_COUNT_PREFIX}{output}"),
        kind,
    })
}

/// Whether the state merge can accumulate this SUM result type exactly.  The
/// merge kernel accumulates Int64 and Decimal128 without loss; a Float64
/// accumulator cannot recover a small surviving value after a large row is
/// retracted (`[1e20, 1]` minus `1e20`), so floating sums and averages stay on
/// the row/recompute path.
fn mv_state_measure_supported(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Int64 | DataType::Decimal128(..))
}

/// The argument of a non-DISTINCT aggregate call, or `None` for an empty or
/// unsupported argument.  Shared by the SUM, COUNT and AVG planner branches so
/// they validate arguments identically.
fn aggregate_argument_inner(call: &str) -> Option<&str> {
    let inner = call_inner(call)?.trim();
    (!inner.is_empty() && !inner.to_ascii_uppercase().contains("DISTINCT"))
        .then_some(inner)
}

/// Whether a scalar column supports the `max` merge used to carry it through
/// the compact contribution.
fn mv_state_scalar_orderable(data_type: &DataType) -> bool {
    data_type.is_numeric()
        || matches!(
            data_type,
            DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(..)
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
        )
}

/// Classify a multi-aggregate view for the MV-as-state layout.  `SUM` and
/// `COUNT` accumulators merge by addition, `AVG` merges by its hidden
/// sum/count columns, and scalar expressions over the group keys are constant
/// within a group.  Anything else keeps the row/partial state.
pub(crate) fn multi_agg_mv_state_plan(
    group_keys: &[String],
    aggregates: &[(String, String, DataType)],
    source_schema: &Schema,
) -> Result<Option<MvStatePlan>> {
    // A rendered `FILTER (WHERE ...)` clause follows the closing paren, which
    // the inner-argument extraction below would misread; filtered aggregates
    // keep their dedicated path.
    if aggregates
        .iter()
        .any(|(call, _, _)| call.to_ascii_uppercase().contains("FILTER"))
    {
        return Ok(None);
    }
    // A global view synthesizes the constant group key below; a source or
    // output column already using that name would collide with it.
    let global = group_keys.is_empty();
    if global
        && (source_schema
            .field_with_name(IVM_GLOBAL_GROUP_COLUMN)
            .is_ok()
            || aggregates
                .iter()
                .any(|(_, output, _)| output == IVM_GLOBAL_GROUP_COLUMN))
    {
        return Ok(None);
    }
    let is_avg = |call: &str| {
        let call = call.trim();
        call.find('(')
            .is_some_and(|open| call[..open].trim().eq_ignore_ascii_case("avg"))
    };
    let base = aggregates
        .iter()
        .filter(|(call, _, _)| !is_avg(call))
        .map(|(call, output, data_type)| {
            (call.clone(), output.clone(), data_type.clone())
        })
        .collect::<Vec<_>>();
    // A computed output with no call parentheses is a constant expression
    // (for example the `1 AS id` of a global aggregate); the partial plan
    // cannot classify it, so validate it as a scalar here.
    let constants = base
        .iter()
        .filter(|(call, _, _)| !call.contains('('))
        .cloned()
        .collect::<Vec<_>>();
    let base = base
        .into_iter()
        .filter(|(call, _, _)| call.contains('('))
        .collect::<Vec<_>>();
    let mut measures = Vec::new();
    let mut count_columns = Vec::new();
    let mut sum_counts = Vec::new();
    let mut scalars = Vec::new();
    let mut indicators = Vec::new();
    if !base.is_empty() {
        let Some(plan) = multi_agg_partial_plan(group_keys, &base, source_schema)? else {
            return Ok(None);
        };
        let mut indicator_session: Option<(SessionContext, DFSchema)> = None;
        for column in &plan.columns {
            let Some((_, _, data_type)) =
                base.iter().find(|(_, output, _)| output == &column.output)
            else {
                return Ok(None);
            };
            match column.kind {
                MultiAggPartialKind::Sum => {
                    if !mv_state_measure_supported(data_type) {
                        return Ok(None);
                    }
                    let Some(inner) = aggregate_argument_inner(&column.call) else {
                        return Ok(None);
                    };
                    measures.push((
                        inner.to_string(),
                        column.output.clone(),
                        data_type.clone(),
                    ));
                    sum_counts.push(MvStateSumCount {
                        output: column.output.clone(),
                        count_column: format!("__ivm_sumcnt_{}", column.output),
                    });
                }
                MultiAggPartialKind::Count => {
                    if !matches!(data_type, DataType::Int64) {
                        return Ok(None);
                    }
                    let Some(inner) = aggregate_argument_inner(&column.call) else {
                        return Ok(None);
                    };
                    // `COUNT(*)` counts rows; `COUNT(x)` counts non-nulls.
                    // Both are sums of a 0/1 expression, so the existing
                    // measure merge maintains them exactly under deletes.
                    let measure_inner = if inner == "*" {
                        "1".to_string()
                    } else {
                        format!(
                            "(case when {inner} is not null then cast(1 as bigint) else cast(0 as bigint) end)"
                        )
                    };
                    count_columns.push(column.output.clone());
                    measures.push((
                        measure_inner,
                        column.output.clone(),
                        DataType::Int64,
                    ));
                }
                MultiAggPartialKind::Scalar => {
                    if !mv_state_scalar_orderable(data_type) {
                        return Ok(None);
                    }
                    scalars.push((
                        column.call.clone(),
                        column.output.clone(),
                        data_type.clone(),
                    ));
                }
                MultiAggPartialKind::Min | MultiAggPartialKind::Max => {
                    if !matches!(data_type, DataType::Int64) {
                        return Ok(None);
                    }
                    if indicator_session.is_none() {
                        indicator_session = Some((
                            refresh_session_local(),
                            DFSchema::try_from(source_schema.clone()).map_err(
                                |error| report!("invalid source schema: {error}"),
                            )?,
                        ));
                    }
                    let (context, df_schema) =
                        indicator_session.as_ref().expect("indicator session");
                    let Some(indicator) = mv_state_indicator(
                        context,
                        df_schema,
                        &column.call,
                        &column.output,
                    ) else {
                        return Ok(None);
                    };
                    indicators.push(indicator);
                }
            }
        }
    }
    for (call, output, data_type) in &constants {
        let context = refresh_session_local();
        let df_schema = DFSchema::try_from(source_schema.clone())
            .map_err(|error| report!("invalid source schema: {error}"))?;
        let Ok(expression) = context.state().create_logical_expr(call, &df_schema) else {
            return Ok(None);
        };
        let mut invalid = false;
        expression
            .apply(|node| {
                match node {
                    datafusion::prelude::Expr::AggregateFunction(_)
                    | datafusion::prelude::Expr::WindowFunction(_) => {
                        invalid = true;
                    }
                    datafusion::prelude::Expr::Column(column)
                        if !group_keys.contains(&column.name) =>
                    {
                        invalid = true;
                    }
                    _ => {}
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .map_err(|_| report!("invalid aggregate expression {call:?}"))?;
        if invalid {
            return Ok(None);
        }
        scalars.push((call.clone(), output.clone(), data_type.clone()));
    }
    let mut averages = Vec::new();
    for (call, output, result) in aggregates.iter().filter(|(call, _, _)| is_avg(call)) {
        let Some(inner) = aggregate_argument_inner(call) else {
            return Ok(None);
        };
        // Preserve per-row conversion (DataFusion coerces integer/float AVG
        // arguments to Float64); floating accumulators cannot retract exactly
        // and wide decimal sums stay on the row/recompute path.
        let Ok((input_type, _)) = expression_type(source_schema, inner) else {
            return Ok(None);
        };
        let Ok(sum_type) = avg_sum_data_type(&input_type) else {
            return Ok(None);
        };
        if !mv_state_measure_supported(&sum_type)
            || !matches!(result, DataType::Float64 | DataType::Decimal128(..))
        {
            return Ok(None);
        }
        averages.push(MvStateAverage {
            inner: inner.to_string(),
            output: output.clone(),
            sum_column: format!("__ivm_avgsum_{output}"),
            sum_type,
            count_column: format!("__ivm_avgcnt_{output}"),
        });
    }
    if measures.is_empty() && indicators.is_empty() && averages.is_empty() {
        return Ok(None);
    }
    if global {
        // A global MIN/MAX over an empty source is NULL, which the indicator
        // merge cannot express; keep those on the recompute path.  Scalars of
        // a global view are constants (they may not reference any group key)
        // and are emitted as plain literals, so their types must round-trip
        // through the contribution casts.
        if !indicators.is_empty()
            || scalars.iter().any(|(_, _, data_type)| {
                !matches!(
                    data_type,
                    DataType::Int64 | DataType::Float64 | DataType::Decimal128(..)
                )
            })
        {
            return Ok(None);
        }
    }
    Ok(Some(MvStatePlan {
        measures,
        scalars,
        indicators,
        averages,
        count_columns,
        sum_counts,
    }))
}

/// The schema of a multi-aggregate MV that is also its own accumulator state.
/// It is the ordinary MV schema plus the hidden state columns and the
/// per-group row count.
pub fn multi_agg_mv_state_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    columns: &[(String, DataType)],
    hidden: &[(String, DataType)],
) -> Result<SchemaRef> {
    let base = multi_agg_mv_schema_for(source_schema, group_keys, group_exprs, columns)?;
    let mut fields = base
        .fields()
        .iter()
        .map(|field| Arc::new(field.as_ref().clone()))
        .collect::<Vec<_>>();
    // A global view's single accumulator row is keyed by a synthesized
    // constant so the state merge and merge-on-read treat it like any group.
    if group_keys.is_empty() && group_exprs.is_empty() {
        if fields
            .iter()
            .any(|field| field.name() == IVM_GLOBAL_GROUP_COLUMN)
        {
            return Err(report!(
                "hidden state column {IVM_GLOBAL_GROUP_COLUMN} collides with the MV schema"
            ));
        }
        fields.insert(
            0,
            Arc::new(Field::new(IVM_GLOBAL_GROUP_COLUMN, DataType::Int64, false)),
        );
    }
    let mut index = fields
        .iter()
        .position(|field| field.name() == IVM_ROW_KINDS_COLUMN)
        .unwrap_or(fields.len());
    for (name, data_type) in hidden {
        if fields.iter().any(|field| field.name() == name) {
            return Err(report!(
                "hidden state column {name} collides with the MV schema"
            ));
        }
        fields.insert(
            index,
            Arc::new(Field::new(name.clone(), data_type.clone(), true)),
        );
        index += 1;
    }
    fields.insert(
        index,
        Arc::new(Field::new(IVM_ROW_COUNT_COLUMN, DataType::Int64, false)),
    );
    Ok(Arc::new(Schema::new(fields)))
}

/// An aggregate view over one source with any mix of supported aggregate
/// functions in a single statement.
#[derive(Debug, Clone)]
pub struct MultiAggView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to [`Self::group_keys`].
    pub group_exprs: Vec<String>,
    /// `(rendered call, MV column, result type)` per aggregate.
    pub aggregates: Vec<(String, String, DataType)>,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized columns.
    pub having: Option<String>,
    /// The extra source a `HAVING` subquery reads, when the statement has
    /// one.
    pub having_lookup: Option<HavingLookup>,
    /// Optional keyed state for the plain SUM shape.
    pub state: Option<IvmTable>,
    /// Whether the MV is also the per-group accumulator state.
    pub mv_state: bool,
}

/// A resolved [`crate::runtime::HavingLookupSpec`].
#[derive(Debug, Clone)]
pub struct HavingLookup {
    /// The lookup source table.
    pub table: IvmTable,
    /// The rendered aggregate over the lookup rows.
    pub aggregate: String,
    /// The group keys joined to the lookup keys; empty means a cross join.
    pub join_keys: Vec<String>,
    /// The lookup keys, aligned with `join_keys`.
    pub right_keys: Vec<String>,
    /// The name the joined value carries in the recompute SQL.
    pub column: String,
    /// An optional filter the lookup rows must satisfy.
    pub filter: Option<String>,
    /// Whether the passing set shrinks as the lookup value grows.
    pub decreasing: bool,
}

impl MultiAggView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        aggregates: Vec<(String, String, DataType)>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            aggregates,
            filter: None,
            having: None,
            having_lookup: None,
            state: None,
            mv_state: false,
        }
    }

    /// Attach the keyed accumulator state.
    pub fn with_state(mut self, state: IvmTable) -> Self {
        self.state = Some(state);
        self
    }

    /// Use the MV itself as the per-group accumulator state.
    pub fn with_mv_state(mut self) -> Self {
        self.mv_state = true;
        self
    }

    /// The extra source a `HAVING` subquery reads.
    pub fn with_having_lookup(mut self, lookup: HavingLookup) -> Self {
        self.having_lookup = Some(lookup);
        self
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    fn to_spec(&self) -> Result<ViewSpec> {
        Ok(ViewSpec::MultiAgg {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            aggregates: self
                .aggregates
                .iter()
                .map(|(call, column, data_type)| {
                    Ok(MultiAggSpec {
                        call: call.clone(),
                        column: column.clone(),
                        result: encode_data_type(data_type)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            filter: self.filter.clone(),
            having: self.having.clone(),
            having_lookup: self.having_lookup.as_ref().map(|lookup| {
                crate::runtime::HavingLookupSpec {
                    table_id: lookup.table.table_id.clone(),
                    aggregate: lookup.aggregate.clone(),
                    join_keys: lookup.join_keys.clone(),
                    right_keys: lookup.right_keys.clone(),
                    column: lookup.column.clone(),
                    filter: lookup.filter.clone(),
                    decreasing: lookup.decreasing,
                }
            }),
            state_table_id: self.state.as_ref().map(|state| state.table_id.clone()),
            mv_state: self.mv_state,
        })
    }

    fn parts(&self) -> Result<RecomputeParts<'_>> {
        let (first_call, first_column, _) = self.aggregates.first().ok_or_else(|| {
            report!("a multi-aggregate view needs at least one aggregate")
        })?;
        Ok(RecomputeParts {
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: first_call.clone(),
            column: first_column.clone(),
            extra_aggregates: self.aggregates[1..]
                .iter()
                .map(|(call, column, _)| RecomputeAggregate {
                    call: call.clone(),
                    column: column.clone(),
                })
                .collect(),
            distinct_columns: None,
            lookup: self.having_lookup.as_ref().map(|lookup| RecomputeLookup {
                table: &lookup.table,
                aggregate: lookup.aggregate.as_str(),
                join_keys: lookup.join_keys.as_slice(),
                right_keys: lookup.right_keys.as_slice(),
                column: lookup.column.as_str(),
                filter: lookup.filter.as_deref(),
                decreasing: lookup.decreasing,
                precomputed: false,
            }),
            filter: self.filter.as_deref(),
            having: self.having.as_deref(),
        })
    }
}

/// Validate that a computed-aggregate view can be maintained.
fn validate_computed_agg_view(view: &ComputedAggView) -> Result<()> {
    if view.function.is_empty() {
        return Err(report!(
            "computed aggregate view {} has no function",
            view.view_id
        ));
    }
    if view.arguments.is_empty() {
        return Err(report!(
            "computed aggregate view {} has no arguments",
            view.view_id
        ));
    }
    for argument in &view.arguments {
        match (&argument.expr, &argument.column) {
            (Some(expression), _) => {
                expression_type(&view.source.schema, expression)?;
            }
            (None, Some(column)) => {
                field_type(&view.source.schema, column)?;
            }
            (None, None) => {
                return Err(report!(
                    "computed aggregate view {} has an empty argument",
                    view.view_id
                ));
            }
        }
    }
    Ok(())
}

/// A `VAR_*`/`STDDEV_*` view over a source table.
///
/// The statistic is recomputed from the affected groups' current source rows,
/// which keeps the result identical to the native aggregate.
#[derive(Debug, Clone)]
pub struct VarianceView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table: the group keys and the statistic.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to
    /// [`Self::group_keys`]; empty means every key is a plain column.
    pub group_exprs: Vec<String>,
    /// The value column; `None` when the argument is an expression.
    pub value_column: Option<String>,
    /// The rendered value expression.
    pub value_expr: Option<String>,
    /// Which statistic is maintained.
    pub statistic: VarianceKind,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized column.
    pub having: Option<String>,
}

impl VarianceView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_key: impl Into<String>,
        value_column: impl Into<String>,
        kind: VarianceKind,
    ) -> Self {
        Self::new_with_group_keys(
            view_id,
            source,
            mv,
            vec![group_key.into()],
            value_column,
            kind,
        )
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        value_column: impl Into<String>,
        kind: VarianceKind,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            statistic: kind,
            filter: None,
            having: None,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// Aggregate over a rendered scalar expression (`VAR_SAMP(v * 2)`).
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::Variance {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            statistic: self.statistic,
            filter: self.filter.clone(),
            having: self.having.clone(),
        }
    }
}

/// The schema of a [`VarianceView`] materialized view: the group keys and the
/// statistic (nullable; a sample needs at least two values).
pub fn variance_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
    kind: VarianceKind,
) -> Result<SchemaRef> {
    variance_groups_mv_schema_for(
        source_schema,
        group_keys,
        &[],
        Some(value_column),
        None,
        kind,
    )
}

/// The schema of a [`VarianceView`] materialized view with optional group and
/// value expressions.
pub fn variance_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
    kind: VarianceKind,
) -> Result<SchemaRef> {
    let value_type = aggregate_value_type(source_schema, value_column, value_expr)?;
    variance_result_type(&value_type)?;
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    fields.push(Arc::new(Field::new(
        kind.column_name(),
        DataType::Float64,
        true,
    )));
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// The result type of a variance/stddev aggregate.
fn variance_result_type(value_type: &DataType) -> Result<DataType> {
    Ok(match value_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64 => DataType::Float64,
        other => {
            return Err(report!("variance is not supported for value type {other}"));
        }
    })
}

/// The result type of a `MEDIAN` aggregate: the optimizer coerces integers to
/// Float64; floats keep their width.
fn median_result_type(value_type: &DataType) -> Result<DataType> {
    Ok(match value_type {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => DataType::Float64,
        DataType::Float32 | DataType::Float64 => value_type.clone(),
        other => {
            return Err(report!("median is not supported for value type {other}"));
        }
    })
}

/// The derived column of a [`BoolAggView`] materialized view.
pub fn bool_agg_output_column(kind: BoolAggKind, value_column: Option<&str>) -> String {
    match value_column {
        Some(column) => format!("{}_{column}", kind.sql_name()),
        None => format!("{}_value", kind.sql_name()),
    }
}

/// A `BOOL_AND(value)` / `BOOL_OR(value)` view over a source table.
///
/// The aggregate is recomputed from the affected groups' current rows, like
/// the other unmergeable aggregates (NULL inputs are ignored by DataFusion's
/// implementation).
#[derive(Debug, Clone)]
pub struct BoolAggView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table: the group keys and the statistic.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to [`Self::group_keys`].
    pub group_exprs: Vec<String>,
    /// The boolean value column; `None` when the argument is an expression.
    pub value_column: Option<String>,
    /// The rendered value expression.
    pub value_expr: Option<String>,
    /// `true` for `BOOL_AND`, `false` for `BOOL_OR`.
    pub kind: BoolAggKind,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized column.
    pub having: Option<String>,
}

impl BoolAggView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_key: impl Into<String>,
        value_column: impl Into<String>,
        kind: BoolAggKind,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys: vec![group_key.into()],
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            kind,
            filter: None,
            having: None,
        }
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        value_column: impl Into<String>,
        kind: BoolAggKind,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            kind,
            filter: None,
            having: None,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// Aggregate over a rendered scalar expression.
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::BoolAgg {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            bool_agg: self.kind,
            filter: self.filter.clone(),
            having: self.having.clone(),
        }
    }

    fn parts(&self) -> RecomputeParts<'_> {
        RecomputeParts {
            lookup: None,
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: format!(
                "{}({})",
                self.kind.sql_name(),
                aggregate_value_sql(
                    self.value_column.as_deref(),
                    self.value_expr.as_deref()
                )
            ),
            column: bool_agg_output_column(self.kind, self.value_column.as_deref()),
            distinct_columns: None,
            filter: self.filter.as_deref(),
            having: self.having.as_deref(),
            extra_aggregates: Vec::new(),
        }
    }
}

/// The result type of `BOOL_AND`/`BOOL_OR`: only booleans are supported.
fn bool_agg_result_type(value_type: &DataType) -> Result<()> {
    match value_type {
        DataType::Boolean => Ok(()),
        other => Err(report!(
            "BOOL_AND/BOOL_OR is not supported for value type {other}"
        )),
    }
}

/// The schema of a [`BoolAggView`] materialized view with optional group and
/// value expressions.
pub fn bool_agg_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
    kind: BoolAggKind,
) -> Result<SchemaRef> {
    let value_type = aggregate_value_type(source_schema, value_column, value_expr)?;
    bool_agg_result_type(&value_type)?;
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    fields.push(Arc::new(Field::new(
        bool_agg_output_column(kind, value_column),
        DataType::Boolean,
        true,
    )));
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// The schema of a [`BoolAggView`] materialized view deriving the types from
/// the source schema.
pub fn bool_agg_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
    kind: BoolAggKind,
) -> Result<SchemaRef> {
    bool_agg_groups_mv_schema_for(
        source_schema,
        group_keys,
        &[],
        Some(value_column),
        None,
        kind,
    )
}

/// The derived column of an [`ApproxDistinctView`] materialized view.
pub fn approx_distinct_output_column(value_column: Option<&str>) -> String {
    match value_column {
        Some(column) => format!("approx_distinct_{column}"),
        None => "approx_distinct_value".to_string(),
    }
}

/// An `APPROX_DISTINCT(value)` view over a source table.
///
/// The statistic is recomputed from the affected groups' current rows like
/// the other unmergeable aggregates; DataFusion's sketch update is order
/// independent, so the result matches a full rebuild.
#[derive(Debug, Clone)]
pub struct ApproxDistinctView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table: the group keys and the statistic.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to [`Self::group_keys`].
    pub group_exprs: Vec<String>,
    /// The value column; `None` when the argument is an expression.
    pub value_column: Option<String>,
    /// The rendered value expression.
    pub value_expr: Option<String>,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized column.
    pub having: Option<String>,
}

impl ApproxDistinctView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_key: impl Into<String>,
        value_column: impl Into<String>,
    ) -> Self {
        Self::new_with_group_keys(
            view_id,
            source,
            mv,
            vec![group_key.into()],
            value_column,
        )
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        value_column: impl Into<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            filter: None,
            having: None,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// Aggregate over a rendered scalar expression.
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::ApproxDistinct {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            filter: self.filter.clone(),
            having: self.having.clone(),
        }
    }

    fn parts(&self) -> RecomputeParts<'_> {
        RecomputeParts {
            lookup: None,
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: format!(
                "approx_distinct({})",
                aggregate_value_sql(
                    self.value_column.as_deref(),
                    self.value_expr.as_deref()
                )
            ),
            column: approx_distinct_output_column(self.value_column.as_deref()),
            extra_aggregates: Vec::new(),
            distinct_columns: None,
            filter: self.filter.as_deref(),
            having: self.having.as_deref(),
        }
    }
}

/// The schema of an [`ApproxDistinctView`] materialized view with optional
/// group and value expressions. The approximate count is a `UInt64` (nullable
/// because an all-NULL group has no distinct values).
pub fn approx_distinct_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
) -> Result<SchemaRef> {
    aggregate_value_type(source_schema, value_column, value_expr)?;
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    fields.push(Arc::new(Field::new(
        approx_distinct_output_column(value_column),
        DataType::UInt64,
        true,
    )));
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// The schema of an [`ApproxDistinctView`] materialized view deriving the
/// types from the source schema.
pub fn approx_distinct_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
) -> Result<SchemaRef> {
    approx_distinct_groups_mv_schema_for(
        source_schema,
        group_keys,
        &[],
        Some(value_column),
        None,
    )
}

/// The derived column of an [`ApproxPercentileView`] materialized view.
pub fn approx_percentile_output_column(value_column: Option<&str>) -> String {
    match value_column {
        Some(column) => format!("approx_percentile_cont_{column}"),
        None => "approx_percentile_cont_value".to_string(),
    }
}

/// An `APPROX_PERCENTILE_CONT(value, percentile)` view over a source table.
///
/// The statistic is recomputed from the affected groups' current rows like
/// the other unmergeable aggregates; DataFusion's sketch update is order
/// independent, so the result matches a full rebuild.
#[derive(Debug, Clone)]
pub struct ApproxPercentileView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table: the group keys and the statistic.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to [`Self::group_keys`].
    pub group_exprs: Vec<String>,
    /// The value column; `None` when the argument is an expression.
    pub value_column: Option<String>,
    /// The rendered value expression.
    pub value_expr: Option<String>,
    /// The percentile (a SQL float literal such as `0.5`).
    pub percentile: String,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized column.
    pub having: Option<String>,
}

impl ApproxPercentileView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_key: impl Into<String>,
        value_column: impl Into<String>,
        percentile: impl Into<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys: vec![group_key.into()],
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            percentile: percentile.into(),
            filter: None,
            having: None,
        }
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        value_column: impl Into<String>,
        percentile: impl Into<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            percentile: percentile.into(),
            filter: None,
            having: None,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// Aggregate over a rendered scalar expression.
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::ApproxPercentile {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            percentile: self.percentile.clone(),
            filter: self.filter.clone(),
            having: self.having.clone(),
        }
    }

    fn parts(&self) -> RecomputeParts<'_> {
        RecomputeParts {
            lookup: None,
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: format!(
                "approx_percentile_cont({}, {})",
                aggregate_value_sql(
                    self.value_column.as_deref(),
                    self.value_expr.as_deref()
                ),
                self.percentile
            ),
            column: approx_percentile_output_column(self.value_column.as_deref()),
            extra_aggregates: Vec::new(),
            distinct_columns: None,
            filter: self.filter.as_deref(),
            having: self.having.as_deref(),
        }
    }
}

/// The schema of an [`ApproxPercentileView`] materialized view with optional
/// group and value expressions. The approximate percentile is a `Float64`
/// (nullable because an empty group has no percentile).
pub fn approx_percentile_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
) -> Result<SchemaRef> {
    aggregate_value_type(source_schema, value_column, value_expr)?;
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    fields.push(Arc::new(Field::new(
        approx_percentile_output_column(value_column),
        DataType::Float64,
        true,
    )));
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// The schema of an [`ApproxPercentileView`] materialized view deriving the
/// types from the source schema.
pub fn approx_percentile_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
) -> Result<SchemaRef> {
    approx_percentile_groups_mv_schema_for(
        source_schema,
        group_keys,
        &[],
        Some(value_column),
        None,
    )
}

/// One argument of a [`ComputedAggView`]: a plain column or a rendered
/// scalar expression.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputedAggArg {
    /// The plain column, when the argument is a column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// The rendered expression, when the argument is not a plain column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expr: Option<String>,
}

impl ComputedAggArg {
    /// The rendered SQL of the argument.
    pub fn sql(&self) -> String {
        match (&self.expr, &self.column) {
            (Some(expression), _) => expression.clone(),
            (None, Some(column)) => quote_ident(column),
            (None, None) => String::new(),
        }
    }

    /// The name used in the derived MV column.
    pub fn label(&self) -> String {
        match (&self.column, &self.expr) {
            (Some(column), _) => column.clone(),
            (None, Some(_)) => "value".to_string(),
            (None, None) => "value".to_string(),
        }
    }
}

/// The result type of a [`ComputedAggView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputedAggResult {
    /// The type of the first argument (`BIT_AND`/`BIT_OR`/`BIT_XOR`).
    Value,
    /// `Float64` (correlation, covariance, regression, percentiles).
    Float64,
    /// `UInt64` (`REGR_COUNT`).
    UInt64,
}

/// A deterministic scalar-aggregate view over a source table.
///
/// The statistic is recomputed from the affected groups' current rows like
/// the other unmergeable aggregates.
#[derive(Debug, Clone)]
pub struct ComputedAggView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table: the group keys and the statistic.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to [`Self::group_keys`].
    pub group_exprs: Vec<String>,
    /// The SQL aggregate function name.
    pub function: String,
    /// The aggregate arguments, in order.
    pub arguments: Vec<ComputedAggArg>,
    /// The rendered percentile literal, when the aggregate takes one.
    pub percentile: Option<String>,
    /// The MV column holding the statistic.
    pub column: String,
    /// The result type of the aggregate.
    pub result: ComputedAggResult,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized column.
    pub having: Option<String>,
}

impl ComputedAggView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        function: impl Into<String>,
        arguments: Vec<ComputedAggArg>,
        column: impl Into<String>,
        result: ComputedAggResult,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            function: function.into(),
            arguments,
            percentile: None,
            column: column.into(),
            result,
            filter: None,
            having: None,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// The rendered percentile literal of an ordered-set aggregate.
    pub fn with_percentile(mut self, percentile: impl Into<String>) -> Self {
        self.percentile = Some(percentile.into());
        self
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    /// The rendered aggregate call.
    pub fn aggregate_call(&self) -> String {
        let mut arguments = self
            .arguments
            .iter()
            .map(ComputedAggArg::sql)
            .collect::<Vec<_>>();
        if let Some(percentile) = &self.percentile {
            arguments.push(percentile.clone());
        }
        format!("{}({})", self.function, arguments.join(", "))
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::ComputedAgg {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            function: self.function.clone(),
            arguments: self.arguments.clone(),
            percentile: self.percentile.clone(),
            column: self.column.clone(),
            result: self.result,
            filter: self.filter.clone(),
            having: self.having.clone(),
        }
    }

    fn parts(&self) -> RecomputeParts<'_> {
        RecomputeParts {
            lookup: None,
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: self.aggregate_call(),
            column: self.column.clone(),
            extra_aggregates: Vec::new(),
            distinct_columns: None,
            filter: self.filter.as_deref(),
            having: self.having.as_deref(),
        }
    }
}

/// The schema of a [`ComputedAggView`] materialized view.
pub fn computed_agg_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    column: &str,
    result: ComputedAggResult,
    first_argument: Option<&ComputedAggArg>,
) -> Result<SchemaRef> {
    let data_type = match result {
        ComputedAggResult::Value => {
            let argument = first_argument
                .ok_or_else(|| report!("the aggregate has no first argument"))?;
            match (&argument.expr, &argument.column) {
                (Some(expression), _) => expression_type(source_schema, expression)?.0,
                (None, Some(name)) => field_type(source_schema, name)?,
                (None, None) => {
                    return Err(report!("the aggregate has no first argument"));
                }
            }
        }
        ComputedAggResult::Float64 => DataType::Float64,
        ComputedAggResult::UInt64 => DataType::UInt64,
    };
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    // Every aggregate is nullable: an empty group aggregates to NULL.
    fields.push(Arc::new(Field::new(column, data_type, true)));
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

#[derive(Debug, Clone)]
pub struct MedianView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table: the group keys and the statistic.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to
    /// [`Self::group_keys`]; empty means every key is a plain column.
    pub group_exprs: Vec<String>,
    /// The value column; `None` when the argument is an expression.
    pub value_column: Option<String>,
    /// The rendered value expression.
    pub value_expr: Option<String>,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized column.
    pub having: Option<String>,
}

impl MedianView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_key: impl Into<String>,
        value_column: impl Into<String>,
    ) -> Self {
        Self::new_with_group_keys(
            view_id,
            source,
            mv,
            vec![group_key.into()],
            value_column,
        )
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        value_column: impl Into<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            filter: None,
            having: None,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// Aggregate over a rendered scalar expression (`MEDIAN(v * 2)`).
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::Median {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            filter: self.filter.clone(),
            having: self.having.clone(),
        }
    }
}

/// The schema of a [`MedianView`] materialized view: the group keys and the
/// median (nullable when the group has no rows).
pub fn median_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
) -> Result<SchemaRef> {
    median_groups_mv_schema_for(source_schema, group_keys, &[], Some(value_column), None)
}

/// The schema of a [`MedianView`] materialized view with optional group and
/// value expressions.
pub fn median_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
) -> Result<SchemaRef> {
    let value_type = aggregate_value_type(source_schema, value_column, value_expr)?;
    let value_type = median_result_type(&value_type)?;
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    fields.push(Arc::new(Field::new(IVM_MEDIAN_COLUMN, value_type, true)));
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// The source and statistic of a "recomputed aggregate" view: the statistic
/// cannot be merged from signed deltas, so a refresh recomputes the affected
/// groups from their current source rows.
/// One aggregate of a multi-aggregate recompute view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct RecomputeAggregate {
    /// The rendered aggregate call over the source columns.
    pub(super) call: String,
    /// The MV column holding the aggregate.
    pub(super) column: String,
}

/// A source joined into the recomputed groups for a `HAVING` subquery.
pub(super) struct RecomputeLookup<'a> {
    /// The lookup source table.
    pub(super) table: &'a IvmTable,
    /// The rendered aggregate over the lookup rows.
    pub(super) aggregate: &'a str,
    /// The group keys joined to the lookup keys; empty means a cross join.
    pub(super) join_keys: &'a [String],
    /// The lookup keys, aligned with `join_keys`.
    pub(super) right_keys: &'a [String],
    /// The name the joined value carries in the recompute SQL.
    pub(super) column: &'a str,
    /// An optional filter the lookup rows must satisfy.
    pub(super) filter: Option<&'a str>,
    /// Whether the passing set shrinks as the lookup value grows.
    pub(super) decreasing: bool,
    /// The registered `lookup` frame already carries the aggregate value
    /// (an incrementally maintained global total) under [`Self::column`],
    /// so the join clause reads that column instead of re-aggregating.
    pub(super) precomputed: bool,
}

pub(super) struct RecomputeParts<'a> {
    pub(super) view_id: &'a str,
    pub(super) source: &'a IvmTable,
    pub(super) mv: &'a IvmTable,
    pub(super) group_keys: &'a [String],
    /// The rendered group expressions, parallel to `group_keys`.
    pub(super) group_exprs: &'a [String],
    /// The rendered aggregate call over the source columns (e.g.
    /// `var("v")`, `string_agg("s", ',' order by "k")`).
    pub(super) aggregate_call: String,
    /// The MV column holding the statistic.
    pub(super) column: String,
    /// Additional aggregates materialized alongside the first one (mixed
    /// aggregate kinds in one statement).
    pub(super) extra_aggregates: Vec<RecomputeAggregate>,
    /// The distinct value columns of a multi-column `COUNT(DISTINCT a, b)`:
    /// the aggregate is the count of distinct tuples among the affected
    /// group's rows, computed over a `SELECT DISTINCT` subquery.
    pub(super) distinct_columns: Option<&'a [String]>,
    /// The extra source a `HAVING` subquery reads.
    pub(super) lookup: Option<RecomputeLookup<'a>>,
    pub(super) filter: Option<&'a str>,
    pub(super) having: Option<&'a str>,
}

impl RecomputeParts<'_> {
    /// Every aggregate of the view: the first one and the extras.
    fn aggregates(&self) -> Vec<(&str, &str)> {
        std::iter::once((self.aggregate_call.as_str(), self.column.as_str()))
            .chain(
                self.extra_aggregates.iter().map(|aggregate| {
                    (aggregate.call.as_str(), aggregate.column.as_str())
                }),
            )
            .collect()
    }

    /// The rendered `call as "column"` list.
    fn aggregate_select(&self) -> String {
        self.aggregates()
            .iter()
            .map(|(call, column)| format!("{call} as {}", quote_ident(column)))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// The quoted MV columns of every aggregate, in order.
    fn aggregate_columns(&self) -> Vec<String> {
        self.aggregates()
            .iter()
            .map(|(_, column)| quote_ident(column))
            .collect()
    }
}

impl VarianceView {
    fn parts(&self) -> RecomputeParts<'_> {
        RecomputeParts {
            lookup: None,
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: format!(
                "{}({})",
                self.statistic.sql_name(),
                aggregate_value_sql(
                    self.value_column.as_deref(),
                    self.value_expr.as_deref()
                )
            ),
            column: self.statistic.column_name().to_string(),
            filter: self.filter.as_deref(),
            having: self.having.as_deref(),
            distinct_columns: None,
            extra_aggregates: Vec::new(),
        }
    }
}

impl MedianView {
    fn parts(&self) -> RecomputeParts<'_> {
        RecomputeParts {
            lookup: None,
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: format!(
                "median({})",
                aggregate_value_sql(
                    self.value_column.as_deref(),
                    self.value_expr.as_deref()
                )
            ),
            column: IVM_MEDIAN_COLUMN.to_string(),
            filter: self.filter.as_deref(),
            having: self.having.as_deref(),
            distinct_columns: None,
            extra_aggregates: Vec::new(),
        }
    }
}

/// The derived column of a [`StringAggView`] materialized view.
pub fn string_agg_column(value_column: &str) -> String {
    format!("string_agg_{value_column}")
}

/// The derived column of a `STRING_AGG` view over an expression.
pub fn string_agg_output_column(value_column: Option<&str>) -> String {
    match value_column {
        Some(column) => string_agg_column(column),
        None => "string_agg_value".to_string(),
    }
}

/// The derived column of an [`ArrayAggView`] view over an expression.
pub fn array_agg_output_column(value_column: Option<&str>) -> String {
    match value_column {
        Some(column) => array_agg_column(column),
        None => "array_agg_value".to_string(),
    }
}

/// The result type of `STRING_AGG(value, delimiter)`: the value must be a
/// string column and the concatenation is `LargeUtf8`, like DataFusion's
/// accumulator.
fn string_agg_result_type(value_type: &DataType) -> Result<()> {
    match value_type {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(()),
        other => Err(report!(
            "STRING_AGG is not supported for value type {other}"
        )),
    }
}

/// A `STRING_AGG(value, delimiter ORDER BY order_keys)` view over a source
/// table.
///
/// The concatenation cannot be merged from signed deltas, so a refresh
/// recomputes the affected groups from their current source rows; the
/// aggregate ordering makes the result deterministic.
#[derive(Debug, Clone)]
pub struct StringAggView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table: the group keys and the concatenation.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to
    /// [`Self::group_keys`]; empty means every key is a plain column.
    pub group_exprs: Vec<String>,
    /// The concatenated column; `None` when the argument is an expression.
    pub value_column: Option<String>,
    /// The rendered concatenated expression.
    pub value_expr: Option<String>,
    /// The delimiter, rendered as a SQL string literal (e.g. `','`).
    pub delimiter: String,
    /// The rendered ordering items inside the aggregate.
    pub order_by: Vec<String>,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized column.
    pub having: Option<String>,
}

impl StringAggView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_key: impl Into<String>,
        value_column: impl Into<String>,
        delimiter: impl Into<String>,
        order_by: Vec<String>,
    ) -> Self {
        Self::new_with_group_keys(
            view_id,
            source,
            mv,
            vec![group_key.into()],
            value_column,
            delimiter,
            order_by,
        )
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        value_column: impl Into<String>,
        delimiter: impl Into<String>,
        order_by: Vec<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            delimiter: delimiter.into(),
            order_by,
            filter: None,
            having: None,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// Aggregate over a rendered scalar expression
    /// (`STRING_AGG(CAST(v AS TEXT), ',')`).
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    fn parts(&self) -> RecomputeParts<'_> {
        RecomputeParts {
            lookup: None,
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: format!(
                "string_agg({}, {} order by {})",
                aggregate_value_sql(
                    self.value_column.as_deref(),
                    self.value_expr.as_deref()
                ),
                self.delimiter,
                self.order_by.join(", "),
            ),
            column: string_agg_output_column(self.value_column.as_deref()),
            filter: self.filter.as_deref(),
            having: self.having.as_deref(),
            distinct_columns: None,
            extra_aggregates: Vec::new(),
        }
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::StringAgg {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            delimiter: self.delimiter.clone(),
            order_by: self.order_by.clone(),
            filter: self.filter.clone(),
            having: self.having.clone(),
        }
    }
}

/// The schema of a [`StringAggView`] materialized view: the group keys and the
/// `LargeUtf8` concatenation.
pub fn string_agg_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
) -> Result<SchemaRef> {
    string_agg_groups_mv_schema_for(
        source_schema,
        group_keys,
        &[],
        Some(value_column),
        None,
    )
}

/// The schema of a [`StringAggView`] materialized view with optional group and
/// value expressions.
pub fn string_agg_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
) -> Result<SchemaRef> {
    let value_type = aggregate_value_type(source_schema, value_column, value_expr)?;
    string_agg_result_type(&value_type)?;
    let column = if value_expr.is_some() {
        "string_agg_value".to_string()
    } else {
        string_agg_column(value_column.unwrap_or_default())
    };
    string_agg_schema_for(source_schema, group_keys, group_exprs, column)
}

/// The schema of a [`StringAggView`] materialized view whose value is a
/// rendered expression.
pub fn string_agg_expr_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_expr: &str,
) -> Result<SchemaRef> {
    string_agg_groups_mv_schema_for(
        source_schema,
        group_keys,
        &[],
        None,
        Some(value_expr),
    )
}

/// The `STRING_AGG` materialized view schema given the value column name.
fn string_agg_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    column: String,
) -> Result<SchemaRef> {
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    fields.push(Arc::new(Field::new(column, DataType::LargeUtf8, true)));
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// The derived column of an [`ArrayAggView`] materialized view.
pub fn array_agg_column(value_column: &str) -> String {
    format!("array_agg_{value_column}")
}

/// An `ARRAY_AGG(value ORDER BY order_keys)` view over a source table.
///
/// The collected list cannot be merged from signed deltas, so a refresh
/// recomputes the affected groups from their current source rows; the
/// aggregate ordering makes the result deterministic.
#[derive(Debug, Clone)]
pub struct ArrayAggView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table: the group keys and the collected list.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to
    /// [`Self::group_keys`]; empty means every key is a plain column.
    pub group_exprs: Vec<String>,
    /// The collected column; `None` when the argument is an expression.
    pub value_column: Option<String>,
    /// The rendered collected expression.
    pub value_expr: Option<String>,
    /// The rendered ordering items inside the aggregate.
    pub order_by: Vec<String>,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
}

impl ArrayAggView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_key: impl Into<String>,
        value_column: impl Into<String>,
        order_by: Vec<String>,
    ) -> Self {
        Self::new_with_group_keys(
            view_id,
            source,
            mv,
            vec![group_key.into()],
            value_column,
            order_by,
        )
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        value_column: impl Into<String>,
        order_by: Vec<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            order_by,
            filter: None,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Aggregate over a rendered scalar expression (`ARRAY_AGG(v * 2 ...)`).
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    fn parts(&self) -> RecomputeParts<'_> {
        RecomputeParts {
            lookup: None,
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: format!(
                "array_agg({} order by {})",
                aggregate_value_sql(
                    self.value_column.as_deref(),
                    self.value_expr.as_deref()
                ),
                self.order_by.join(", "),
            ),
            column: array_agg_output_column(self.value_column.as_deref()),
            filter: self.filter.as_deref(),
            having: None,
            distinct_columns: None,
            extra_aggregates: Vec::new(),
        }
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::ArrayAgg {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            order_by: self.order_by.clone(),
            filter: self.filter.clone(),
        }
    }
}

/// The schema of an [`ArrayAggView`] materialized view: the group keys and the
/// collected `List` column.
pub fn array_agg_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
) -> Result<SchemaRef> {
    array_agg_groups_mv_schema_for(
        source_schema,
        group_keys,
        &[],
        Some(value_column),
        None,
    )
}

/// The schema of an [`ArrayAggView`] materialized view with optional group and
/// value expressions.
pub fn array_agg_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
) -> Result<SchemaRef> {
    let value_type = aggregate_value_type(source_schema, value_column, value_expr)?;
    let column = if value_expr.is_some() {
        "array_agg_value".to_string()
    } else {
        array_agg_column(value_column.unwrap_or_default())
    };
    array_agg_schema_for(source_schema, group_keys, group_exprs, column, value_type)
}

/// The schema of an [`ArrayAggView`] materialized view whose value is a
/// rendered expression.
pub fn array_agg_expr_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_expr: &str,
) -> Result<SchemaRef> {
    array_agg_groups_mv_schema_for(source_schema, group_keys, &[], None, Some(value_expr))
}

/// The `ARRAY_AGG` materialized view schema given the value column name and
/// type.
fn array_agg_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    column: String,
    value_type: DataType,
) -> Result<SchemaRef> {
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    fields.push(Arc::new(Field::new(
        column,
        DataType::List(Arc::new(Field::new_list_field(value_type, true))),
        true,
    )));
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// Validate that a multi-aggregate view can be maintained.
fn validate_multi_agg_view(view: &MultiAggView) -> Result<()> {
    if view.aggregates.is_empty() {
        return Err(report!(
            "multi-aggregate view {} needs at least one aggregate",
            view.view_id
        ));
    }
    if let Some(lookup) = &view.having_lookup {
        if lookup.aggregate.is_empty() || lookup.column.is_empty() {
            return Err(report!(
                "multi-aggregate view {} has an empty HAVING lookup",
                view.view_id
            ));
        }
        if view.mv.schema.field_with_name(&lookup.column).is_ok() {
            return Err(report!(
                "multi-aggregate view {}: the HAVING lookup column {} collides \
                 with a materialized column",
                view.view_id,
                lookup.column
            ));
        }
        let right_keys = if lookup.right_keys.is_empty() {
            &lookup.join_keys
        } else {
            &lookup.right_keys
        };
        if lookup.join_keys.len() != right_keys.len() {
            return Err(report!(
                "multi-aggregate view {}: the HAVING lookup needs one right key \
                 per group key",
                view.view_id
            ));
        }
        for (left, right) in lookup.join_keys.iter().zip(right_keys) {
            let left_type = field_type(&view.mv.schema, left)?;
            let right_type = field_type(&lookup.table.schema, right)?;
            if left_type != right_type {
                return Err(report!(
                    "multi-aggregate view {}: HAVING lookup key {right} does not \
                     match the group key {left}",
                    view.view_id
                ));
            }
        }
    }
    let mut names = std::collections::HashSet::new();
    for (call, column, _) in &view.aggregates {
        if call.is_empty() || column.is_empty() {
            return Err(report!(
                "multi-aggregate view {} has an empty aggregate",
                view.view_id
            ));
        }
        if !names.insert(column.as_str()) {
            return Err(report!(
                "multi-aggregate view {}: column {column} is materialized twice",
                view.view_id
            ));
        }
    }
    Ok(())
}

/// The `group_now` SELECT of a recomputed-aggregate refresh/rebuild: the
/// recomputed statistic per group over `src_from`.
///
/// A multi-column distinct count cannot run as DataFusion's
/// `count(DISTINCT a, b)` (the aggregate is not implemented), so it counts the
/// non-NULL tuples of a deduplicated subquery instead.
/// Project the lookup delta onto the joined group key names, so it can take
/// part in the affected-group union.
fn project_lookup_keys(
    frame: DataFrame,
    lookup: &RecomputeLookup<'_>,
) -> Result<Option<DataFrame>> {
    if lookup.join_keys.is_empty() {
        return Ok(None);
    }
    let select = lookup
        .join_keys
        .iter()
        .zip(lookup_right_keys(lookup))
        .map(|(key, right)| col(right.as_str()).alias(key.as_str()))
        .collect::<Vec<_>>();
    Ok(Some(frame.select(select)?))
}

/// The keys the lookup aggregate groups by (falling back to the joined keys).
fn lookup_right_keys<'a>(lookup: &'a RecomputeLookup<'_>) -> &'a [String] {
    if lookup.right_keys.is_empty() {
        lookup.join_keys
    } else {
        lookup.right_keys
    }
}

/// The `from` clause of the lookup aggregate over the registered `lookup`
/// table.
fn lookup_from(parts: &RecomputeParts<'_>) -> String {
    let lookup = parts
        .lookup
        .as_ref()
        .expect("a lookup clause needs the lookup source");
    if lookup.precomputed {
        return "lookup".to_string();
    }
    if !lookup.table.primary_keys.is_empty() {
        format!(
            "lookup where {}{}",
            source_delete_filter("lookup", change_column(lookup.table)),
            filter_clause(lookup.filter),
        )
    } else {
        format!("lookup{}", filter_where(lookup.filter))
    }
}

/// The joined lookup clause of the recompute: a per-key aggregate left join
/// (or a cross join for a global aggregate).  The caller registers the
/// `lookup` table.
fn lookup_join(parts: &RecomputeParts<'_>, left_alias: Option<&str>) -> String {
    let Some(lookup) = &parts.lookup else {
        return String::new();
    };
    let from = lookup_from(parts);
    let column = quote_ident(lookup.column);
    let right_keys = quoted_list(lookup_right_keys(lookup));
    let aggregate = if lookup.precomputed {
        column.clone()
    } else {
        lookup.aggregate.to_string()
    };
    if lookup.join_keys.is_empty() {
        return format!(" cross join (select {aggregate} as {column} from {from}) l");
    }
    let frame = format!(
        "select {right_keys}, {} as {column} from {from} group by {right_keys}",
        lookup.aggregate
    );
    let alias = left_alias.unwrap_or("src");
    let on = lookup
        .join_keys
        .iter()
        .zip(lookup_right_keys(lookup))
        .map(|(key, right)| {
            format!("{alias}.{} = l.{}", quote_ident(key), quote_ident(right))
        })
        .collect::<Vec<_>>()
        .join(" and ");
    format!(" left join ({frame}) l on {on}")
}

fn recompute_group_now_sql(
    parts: &RecomputeParts<'_>,
    keys: &str,
    src_from: &str,
) -> String {
    let base = match parts.distinct_columns {
        Some(distinct) => {
            let column = quote_ident(&parts.column);
            let distinct_list = quoted_list(distinct);
            let not_null = distinct
                .iter()
                .map(|column| format!("{} is not null", quote_ident(column)))
                .collect::<Vec<_>>()
                .join(" and ");
            format!(
                "select {keys}, count(case when {not_null} then 1 end) as {column} \
                 from (select distinct {keys}, {distinct_list} from {src_from}) \
                 group by {keys}"
            )
        }
        None => format!(
            "select {keys}, {} from {src_from} group by {keys}",
            parts.aggregate_select()
        ),
    };
    let Some(lookup) = &parts.lookup else {
        return base;
    };
    // The lookup value is functionally dependent on the group keys, so the
    // outer select carries it alongside the aggregate columns.
    let column = quote_ident(lookup.column);
    format!(
        "select t.*, l.{column} from ({base}) t{}",
        lookup_join(parts, Some("t"))
    )
}

/// SQL for one recomputed-aggregate refresh window: recompute the affected
/// groups from their current source rows.
fn recompute_refresh_sql(
    parts: &RecomputeParts<'_>,
    epoch: i64,
    lookup_changed: bool,
) -> String {
    recompute_refresh_sql_with_lookup(parts, epoch, lookup_changed, false)
}

fn recompute_refresh_sql_with_lookup(
    parts: &RecomputeParts<'_>,
    epoch: i64,
    lookup_changed: bool,
    precomputed_lookup: bool,
) -> String {
    let precomputed;
    let parts = if precomputed_lookup && let Some(lookup) = parts.lookup.as_ref() {
        precomputed = RecomputeParts {
            view_id: parts.view_id,
            source: parts.source,
            mv: parts.mv,
            group_keys: parts.group_keys,
            group_exprs: parts.group_exprs,
            aggregate_call: parts.aggregate_call.clone(),
            column: parts.column.clone(),
            extra_aggregates: parts.extra_aggregates.clone(),
            distinct_columns: parts.distinct_columns,
            lookup: Some(RecomputeLookup {
                table: lookup.table,
                aggregate: lookup.aggregate,
                join_keys: lookup.join_keys,
                right_keys: lookup.right_keys,
                column: lookup.column,
                filter: lookup.filter,
                decreasing: lookup.decreasing,
                precomputed: true,
            }),
            filter: parts.filter,
            having: parts.having,
        };
        &precomputed
    } else {
        parts
    };
    let keys = quoted_list(parts.group_keys);
    let columns = parts.aggregate_columns().join(", ");
    let agg = &parts.aggregate_call;
    let keyed = !parts.source.primary_keys.is_empty();
    let affected_match =
        key_join_condition_null_safe(SOURCE_ALIAS, "a", parts.group_keys);
    let src_from = if keyed {
        format!(
            "src {SOURCE_ALIAS} where {}{} and exists (select 1 from affected a where {affected_match})",
            source_delete_filter(SOURCE_ALIAS, change_column(parts.source)),
            filter_clause(parts.filter),
        )
    } else {
        let plain_where = filter_where(parts.filter);
        let prefix = if plain_where.is_empty() {
            " where true".to_string()
        } else {
            plain_where
        };
        format!(
            "src {SOURCE_ALIAS}{prefix} and exists (select 1 from affected a where {affected_match})"
        )
    };
    let (stored, now) = (STORED_ALIAS, RECOMPUTED_ALIAS);
    let active_match = key_join_condition_null_safe("a", stored, parts.group_keys);
    let already_match = key_join_condition_null_safe("a", now, parts.group_keys);
    // Groups whose recomputed aggregates equal the stored ones keep their
    // MV row untouched (no delete + reinsert churn when a global lookup
    // re-evaluates every group).  The lookup column is excluded from the
    // comparison: it is refreshed from the lookup table on every pass and
    // never read back from the MV.
    let retained_keys_match = key_join_condition_null_safe(stored, now, parts.group_keys);
    let lookup_column = parts.lookup.as_ref().map(|lookup| lookup.column);
    let mut values_match = parts
        .aggregate_columns()
        .iter()
        .filter(|column| Some(column.as_str()) != lookup_column)
        .map(|column| format!("({stored}.{column} is not distinct from {now}.{column})"))
        .collect::<Vec<_>>();
    if let Some(having) = &parts.having {
        values_match.push(format!("({having})"));
    }
    if values_match.is_empty() {
        values_match.push("true".to_string());
    }
    let retained_match =
        format!("{retained_keys_match} and {}", values_match.join(" and "));
    let having = parts
        .having
        .map(|having| format!(" and ({having})"))
        .unwrap_or_default();
    let group_now = recompute_group_now_sql(parts, &keys, &src_from);
    let _ = agg;
    // A changed lookup re-evaluates the groups it can touch: every active
    // group for a global lookup, the changed keys for a per-key one.
    let affected = if lookup_changed && parts.lookup.is_some() {
        if parts
            .lookup
            .as_ref()
            .is_some_and(|lookup| lookup.join_keys.is_empty())
        {
            format!(
                "select distinct {keys} from src \
                 union select distinct {keys} from mv \
                 where \"rowKinds\" = 'insert' and \"__ivm_epoch\" <> {epoch}"
            )
        } else {
            format!(
                "select {keys} from ({affected}) u \
                 union select distinct {keys} from lookup_delta",
                affected = affected_groups_sql(
                    parts.source,
                    parts.group_keys,
                    keyed,
                    parts.filter,
                    false,
                ),
            )
        }
    } else {
        affected_groups_sql(parts.source, parts.group_keys, keyed, parts.filter, false)
    };
    format!(
        "with affected as ({affected}), \
         group_now as ({group_now}), \
         already as (select distinct {keys} from mv where \"rowKinds\" = 'insert' and \"__ivm_epoch\" = {epoch}), \
         active as (select * from mv where \"rowKinds\" = 'insert' and \"__ivm_epoch\" <> {epoch}), \
         retained as (select distinct {keys} from active {stored} where exists (select 1 from group_now {now} where {retained_match})), \
         deletes as (select {keys}, {columns}, 'delete' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                     from active {stored} \
                     where exists (select 1 from affected a where {active_match}) \
                       and not exists (select 1 from retained r where {retained_s_match})), \
         inserts as (select {keys}, {columns}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                     from group_now {now} \
                     where not exists (select 1 from already a where {already_match}) \
                       and not exists (select 1 from retained r where {retained_p_match}){having}) \
         select * from deletes union all select * from inserts \
         order by {order}, \"rowKinds\"",
        order = quoted_list(&refresh_order_columns(parts.mv, parts.group_keys)),
        retained_s_match = key_join_condition_null_safe("r", stored, parts.group_keys),
        retained_p_match = key_join_condition_null_safe("r", now, parts.group_keys),
    )
}

/// The recompute SQL of a global aggregate: one row over the whole current
/// source.
fn recompute_global_sql(parts: &RecomputeParts<'_>, epoch: i64) -> String {
    let src_where = format!(
        "{}{}",
        source_delete_filter("src", change_column(parts.source)),
        filter_clause(parts.filter),
    );
    let columns = parts.aggregate_columns().join(", ");
    let project =
        format!("select {columns}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\"");
    match &parts.lookup {
        Some(_) => {
            // The lookup value is computed alongside and projected away.
            let lookup_column =
                quote_ident(parts.lookup.as_ref().expect("checked above").column);
            let row = format!(
                "select {}, l.{lookup_column} as {lookup_column} from src{} where {src_where}",
                parts.aggregate_select(),
                lookup_join(parts, None),
            );
            let having = parts
                .having
                .map(|having| format!(" where {having}"))
                .unwrap_or_default();
            format!("{project} from ({row}) t{having}")
        }
        None => {
            let row = format!(
                "select {}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                 from src where {src_where}",
                parts.aggregate_select()
            );
            match parts.having {
                Some(having) => format!("select * from ({row}) t where {having}"),
                None => row,
            }
        }
    }
}

/// SQL for a full recomputed-aggregate rebuild.
fn recompute_rebuild_sql(parts: &RecomputeParts<'_>, epoch: i64) -> String {
    let keys = quoted_list(parts.group_keys);
    let columns = parts.aggregate_columns().join(", ");
    let agg = &parts.aggregate_call;
    let keyed = !parts.source.primary_keys.is_empty();
    let src_from = if keyed {
        format!(
            "src where {}{}",
            source_delete_filter("src", change_column(parts.source)),
            filter_clause(parts.filter),
        )
    } else {
        format!("src{}", filter_where(parts.filter))
    };
    let group_now = recompute_group_now_sql(parts, &keys, &src_from);
    let _ = agg;
    // The predicate is applied where the lookup column is visible.
    let having = parts
        .having
        .map(|having| format!(" where {having}"))
        .unwrap_or_default();
    format!(
        "select {keys}, {columns}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
         from ({group_now}) t{having}"
    )
}

/// Validate that a recomputed-aggregate view can be maintained.
pub(super) fn validate_recompute_view(parts: &RecomputeParts<'_>) -> Result<()> {
    // An empty key list is a global aggregate over the whole source.
    if parts.group_exprs.is_empty() && !parts.group_keys.is_empty() {
        validate_group_keys(parts.source, parts.group_keys, parts.view_id)?;
    }
    group_key_fields(
        parts.source.schema.as_ref(),
        parts.group_keys,
        parts.group_exprs,
    )?;
    if let Some(filter) = parts.filter {
        let context = refresh_session_local();
        parse_filter(&context, &parts.source.schema, filter)?;
    }
    if let Some(having) = parts.having {
        let context = refresh_session_local();
        let mut schema = parts.mv.schema.fields().iter().cloned().collect::<Vec<_>>();
        if let Some(lookup) = &parts.lookup {
            // The lookup value is joined into the recompute and referenced by
            // the predicate, but it is not part of the MV.
            let field = parts
                .mv
                .schema
                .fields()
                .iter()
                .find(|field| field.name() == lookup.column);
            if field.is_none() {
                schema.push(Arc::new(Field::new(
                    lookup.column,
                    lookup_type(&context, lookup)?,
                    true,
                )));
            }
        }
        parse_filter(&context, &Arc::new(Schema::new(schema)), having)?;
    }
    Ok(())
}

/// The result type of the lookup aggregate, inferred by planning the call
/// against the lookup schema.
fn lookup_type(
    context: &SessionContext,
    lookup: &RecomputeLookup<'_>,
) -> Result<DataType> {
    let schema = DFSchema::try_from(lookup.table.schema.as_ref().clone())
        .map_err(|error| report!("invalid lookup schema: {error}"))?;
    let expression = context
        .state()
        .create_logical_expr(lookup.aggregate, &schema)
        .map_err(|error| {
            report!("invalid lookup aggregate {:?}: {error}", lookup.aggregate)
        })?;
    expression.get_type(&schema).map_err(|error| {
        report!("invalid lookup aggregate {:?}: {error}", lookup.aggregate)
    })
}

/// One additive aggregate inside a global `HAVING` lookup expression.
struct LookupAccumulatorAggregate {
    /// The rendered argument expression over the lookup source columns.
    argument: String,
    /// The state column holding the running aggregate value.
    value_column: String,
    /// The state column holding the count of non-null arguments.
    count_column: String,
    /// The Arrow type of the aggregate value.
    value_type: DataType,
}

/// A global `HAVING` lookup expression decomposable into additive aggregates.
/// The lookup value is evaluated from the typed accumulator row instead of
/// scanning the full lookup source on every refresh.
struct LookupAccumulatorPlan {
    aggregates: Vec<LookupAccumulatorAggregate>,
    /// The rendered scalar expression over the accumulator value columns.
    value_sql: String,
    /// The SQL type of the lookup value expression.
    value_type: DataType,
}

impl LookupAccumulatorPlan {
    fn state_schema(&self) -> SchemaRef {
        let mut fields = vec![Field::new("name", DataType::Utf8, false)];
        for aggregate in &self.aggregates {
            fields.push(Field::new(
                &aggregate.value_column,
                aggregate.value_type.clone(),
                true,
            ));
            fields.push(Field::new(&aggregate.count_column, DataType::Int64, true));
        }
        fields.push(Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false));
        fields.push(Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false));
        Arc::new(Schema::new(fields))
    }

    fn state_columns(&self) -> Vec<String> {
        let mut columns = vec!["name".to_string()];
        for aggregate in &self.aggregates {
            columns.push(aggregate.value_column.clone());
            columns.push(aggregate.count_column.clone());
        }
        columns
    }
}

/// How a refresh supplies the `lookup` frame of a `HAVING` view.
enum LookupRefreshPlan {
    /// The raw lookup rows are registered as `lookup`; the refresh SQL
    /// aggregates them (full scan or keyed lookup).
    FullScan { frame: DataFrame },
    /// The accumulator already produced the one-row lookup frame; `value` is
    /// its typed SQL value, which may be SQL NULL.
    Precomputed {
        frame: DataFrame,
        value: ScalarValue,
        commit_ids: Vec<String>,
    },
    /// A shrinking global lookup: the precomputed lookup frame plus the MV
    /// frame restricted to the affected and newly failing groups.
    Restricted {
        frame: DataFrame,
        value: ScalarValue,
        commit_ids: Vec<String>,
        mv_frame: DataFrame,
    },
}

impl LookupRefreshPlan {
    fn frame(&self) -> &DataFrame {
        match self {
            Self::FullScan { frame }
            | Self::Precomputed { frame, .. }
            | Self::Restricted { frame, .. } => frame,
        }
    }

    fn commit_ids(&self) -> &[String] {
        match self {
            Self::FullScan { .. } => &[],
            Self::Precomputed { commit_ids, .. }
            | Self::Restricted { commit_ids, .. } => commit_ids,
        }
    }

    fn precomputed(&self) -> bool {
        matches!(self, Self::Precomputed { .. } | Self::Restricted { .. })
    }

    fn restricted_mv_frame(&self) -> Option<&DataFrame> {
        match self {
            Self::Restricted { mv_frame, .. } => Some(mv_frame),
            _ => None,
        }
    }

    fn value(&self) -> Option<&ScalarValue> {
        match self {
            Self::Precomputed { value, .. } | Self::Restricted { value, .. } => {
                Some(value)
            }
            Self::FullScan { .. } => None,
        }
    }
}

fn lookup_accumulator_sql_type(data_type: &DataType) -> Option<String> {
    match data_type {
        DataType::Decimal128(precision, scale) => {
            Some(format!("DECIMAL({precision},{scale})"))
        }
        DataType::Int64 => Some("BIGINT".to_string()),
        DataType::Float64 => Some("DOUBLE".to_string()),
        _ => None,
    }
}

fn render_lookup_expr(expr: &Expr) -> Result<String> {
    let stripped = expr
        .clone()
        .transform_down(|node| match node {
            Expr::Column(column) if column.relation.is_some() => Ok(Transformed::yes(
                Expr::Column(Column::from_name(column.name.clone())),
            )),
            other => Ok(Transformed::no(other)),
        })
        .map_err(|error| report!("lookup expression: {error}"))?
        .data;
    let ast = Unparser::default()
        .expr_to_sql(&stripped)
        .map_err(|error| report!("lookup expression {error}"))?;
    Ok(ast.to_string())
}

/// Decompose a global lookup aggregate expression into additive `SUM`s.
/// Returns `None` for shapes that cannot be maintained incrementally; the
/// caller then keeps the existing full lookup evaluation path.
fn lookup_accumulator_plan(
    lookup: &RecomputeLookup<'_>,
) -> Result<Option<LookupAccumulatorPlan>> {
    let df_schema = DFSchema::try_from(lookup.table.schema.as_ref().clone())
        .map_err(|error| report!("invalid lookup schema: {error}"))?;
    let context = refresh_session_local();
    let Ok(expression) = context
        .state()
        .create_logical_expr(lookup.aggregate, &df_schema)
    else {
        return Ok(None);
    };
    let value_type = match expression.get_type(&df_schema) {
        Ok(data_type) => data_type,
        Err(_) => return Ok(None),
    };
    if lookup_accumulator_sql_type(&value_type).is_none() {
        return Ok(None);
    }
    let mut aggregates = Vec::new();
    let mut unsupported = false;
    let rewritten = match expression.clone().transform_down(|node| {
        let original = node.clone();
        match node {
            Expr::AggregateFunction(function) => {
                let name = function.func.name().to_ascii_lowercase();
                if name != "sum"
                    || function.params.distinct
                    || function.params.filter.is_some()
                    || function.params.args.len() != 1
                {
                    unsupported = true;
                    return Ok(Transformed::yes(original));
                }
                let aggregate_expr = Expr::AggregateFunction(function.clone());
                let Ok(data_type) = aggregate_expr.get_type(&df_schema) else {
                    unsupported = true;
                    return Ok(Transformed::yes(original));
                };
                if lookup_accumulator_sql_type(&data_type).is_none() {
                    unsupported = true;
                    return Ok(Transformed::yes(original));
                }
                let Ok(argument) = render_lookup_expr(&function.params.args[0]) else {
                    unsupported = true;
                    return Ok(Transformed::yes(original));
                };
                let index = aggregates.len();
                let value_column = format!("__ivm_lookup_value_{index}");
                let count_column = format!("__ivm_lookup_count_{index}");
                aggregates.push(LookupAccumulatorAggregate {
                    argument,
                    value_column: value_column.clone(),
                    count_column,
                    value_type: data_type,
                });
                Ok(Transformed::yes(Expr::Column(Column::from_name(
                    value_column,
                ))))
            }
            _ => Ok(Transformed::no(original)),
        }
    }) {
        Ok(transformed) => transformed.data,
        Err(_) => return Ok(None),
    };
    if unsupported || aggregates.is_empty() {
        return Ok(None);
    }
    let Ok(value_sql) = render_lookup_expr(&rewritten) else {
        return Ok(None);
    };
    Ok(Some(LookupAccumulatorPlan {
        aggregates,
        value_sql,
        value_type,
    }))
}

struct StageGuard {
    dir: std::path::PathBuf,
}

impl Drop for StageGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct KeyedContributions {
    frame: DataFrame,
    _guard: StageGuard,
}

/// The schema of the narrow index of a recomputed aggregate: the group keys,
/// the source primary key, the source range partition columns and the
/// bookkeeping columns.  The index stores no aggregate payload; a refresh
/// resolves the source rows of the affected groups by primary key.
pub(super) fn recomputed_index_schema_for(
    source: &IvmTable,
    group_keys: &[String],
    group_exprs: &[String],
) -> Result<SchemaRef> {
    let mut fields = super::group_key_fields(&source.schema, group_keys, group_exprs)?;
    let mut add = |name: &str| -> Result<()> {
        if fields.iter().any(|field| field.name() == name) {
            return Ok(());
        }
        let field = source.schema.field_with_name(name)?;
        fields.push(Arc::new(Field::new(
            name,
            field.data_type().clone(),
            field.is_nullable(),
        )));
        Ok(())
    };
    for key in &source.primary_keys {
        add(key)?;
    }
    for column in &source.range_partition_columns {
        add(column)?;
    }
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

impl IvmRuntime {
    /// Ensure the typed accumulator state of a decomposable global `HAVING`
    /// lookup.  Missing state while the view is populated is not fatal: the
    /// caller keeps the full lookup evaluation path and the next rebuild
    /// recreates the state.
    async fn ensure_lookup_accumulator_state(
        &self,
        parts: &RecomputeParts<'_>,
        plan: &LookupAccumulatorPlan,
        allow_populated: bool,
    ) -> Result<Option<IvmTable>> {
        let schema = plan.state_schema();
        if let Some(existing) = self
            .metadata
            .get_state(parts.view_id, StateRole::LookupAggregateState)
            .await?
        {
            let table = self.open_table_by_id(&existing.table_id).await?;
            if table.schema == schema && table.primary_keys == ["name".to_string()] {
                return Ok(Some(table));
            }
            self.metadata
                .unregister_state(parts.view_id, StateRole::LookupAggregateState)
                .await?;
            let _ = self
                .client
                .drop_table(&table.table_name, &table.namespace)
                .await;
            if !allow_populated && !parts.mv.current_files(&self.client).await?.is_empty()
            {
                return Ok(None);
            }
        } else if !allow_populated
            && !parts.mv.current_files(&self.client).await?.is_empty()
        {
            return Ok(None);
        }
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let mut options = IvmTableOptions::new(
            format!("{}__ivm_lookup_state_{suffix}", parts.mv.table_name),
            format!("{}__ivm_lookup_state_{suffix}", parts.mv.table_path),
            schema,
        )
        .with_namespace(parts.mv.namespace.clone())
        .with_domain(parts.mv.domain.clone())
        .with_creator(parts.mv.creator.clone())
        .with_primary_keys(vec!["name".to_string()])
        .with_cdc_column(IVM_ROW_KINDS_COLUMN)
        .with_file_format(keyed_state_file_format());
        options.hash_bucket_num = parts.mv.hash_bucket_num.clone();
        let table = create_ivm_table(&self.client, options).await?;
        self.metadata
            .register_state(parts.view_id, StateRole::LookupAggregateState, &table)
            .await?;
        Ok(Some(table))
    }

    /// Seed the lookup accumulator state from the baseline lookup snapshot
    /// during a rebuild, and return its initial typed scalar value.
    async fn initialize_lookup_accumulator(
        &self,
        lookup: &RecomputeLookup<'_>,
        plan: &LookupAccumulatorPlan,
        state: &IvmTable,
        groups: &[PartitionFiles],
        epoch: i64,
    ) -> Result<(Vec<String>, ScalarValue)> {
        let context = refresh_session_local();
        state.truncate(&self.client).await?;
        context.register_table(
            "__ivm_lookup_full_source",
            Arc::new(self.table_provider_groups(lookup.table, groups.to_vec())),
        )?;
        let mut select = vec!["'lookup' AS name".to_string()];
        for aggregate in &plan.aggregates {
            let type_sql = lookup_accumulator_sql_type(&aggregate.value_type)
                .ok_or_else(|| report!("unsupported lookup accumulator type"))?;
            select.push(format!(
                "CAST(SUM(({})) AS {type_sql}) AS {}",
                aggregate.argument,
                quote_ident(&aggregate.value_column)
            ));
            select.push(format!(
                "CAST(COUNT(({})) AS BIGINT) AS {}",
                aggregate.argument,
                quote_ident(&aggregate.count_column)
            ));
        }
        let base = context
            .sql(&format!(
                "SELECT {} FROM __ivm_lookup_full_source{}",
                select.join(", "),
                filter_where(lookup.filter)
            ))
            .await?;
        let ops = base
            .clone()
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?
            .sort_by(vec![column_expr("name")])?;
        let outcome = append_dataframe(state, &self.client, ops).await?;
        context.register_table("__ivm_lookup_value_src", base.into_view())?;
        let (_frame, value) = self
            .evaluate_lookup_value(&context, lookup, plan, "__ivm_lookup_value_src")
            .await?;
        Ok((outcome.commit_ids, value))
    }

    /// Evaluate the lookup expression over a registered one-row accumulator
    /// frame, returning the one-row lookup frame and its typed (possibly NULL)
    /// scalar value.  The frame is not registered here; the caller registers
    /// the chosen lookup frame once.
    async fn evaluate_lookup_value(
        &self,
        context: &SessionContext,
        lookup: &RecomputeLookup<'_>,
        plan: &LookupAccumulatorPlan,
        source_table: &str,
    ) -> Result<(DataFrame, ScalarValue)> {
        let column = quote_ident(lookup.column);
        let frame = context
            .sql(&format!(
                "SELECT ({}) AS {column} FROM {source_table}",
                plan.value_sql
            ))
            .await?;
        let schema = Arc::new(frame.schema().as_arrow().clone());
        let batches = frame.collect().await?;
        let mut value = ScalarValue::try_from(&plan.value_type)?;
        for batch in &batches {
            if batch.num_rows() == 0 {
                continue;
            }
            value = ScalarValue::try_from_array(batch.column(0), 0)?;
            break;
        }
        let frame = if batches.is_empty() {
            dataframe(context, Vec::new(), &schema)?
        } else {
            context.read_batches(batches)?
        };
        Ok((frame, value))
    }

    /// Refresh a global lookup value from its typed accumulator row and the
    /// lookup source window.  Returns `None` only when the accumulator state
    /// is unavailable; an available SQL NULL is `Some` with a typed NULL
    /// value.  The returned lookup frame is not registered.
    async fn incremental_lookup_value(
        &self,
        context: &SessionContext,
        lookup: &RecomputeLookup<'_>,
        plan: &LookupAccumulatorPlan,
        state: &IvmTable,
        lookup_window: Option<&SourceWindow>,
        epoch: i64,
    ) -> Result<Option<(DataFrame, ScalarValue, Vec<String>)>> {
        context.register_table(
            "__ivm_lookup_acc_state",
            Arc::new(self.table_provider(state)),
        )?;
        let old_batches = context
            .sql("SELECT * FROM __ivm_lookup_acc_state WHERE name = 'lookup'")
            .await?
            .collect()
            .await?;
        if old_batches.iter().all(|batch| batch.num_rows() == 0) {
            return Ok(None);
        }
        let old_epoch = old_batches.iter().find_map(|batch| {
            let index = batch.schema().index_of(IVM_EPOCH_COLUMN).ok()?;
            let epochs = batch.column(index).as_any().downcast_ref::<Int64Array>()?;
            (!epochs.is_empty() && !epochs.is_null(0)).then(|| epochs.value(0))
        });
        let mut commit_ids = Vec::new();
        let lookup_changed =
            lookup_window.is_some_and(|window| !window.added_files.is_empty());
        // Replaying a window whose additive state write already landed must
        // not apply the delta a second time.
        let already_applied = old_epoch.is_some_and(|old| old >= epoch);
        if lookup_changed && !already_applied {
            let window = lookup_window.expect("checked above");
            let delta = super::signed_source_delta(
                self,
                context,
                lookup.table,
                window,
                lookup.filter,
            )
            .await?;
            let weight = quote_ident(&delta.weight_column);
            context.register_table("__ivm_lookup_delta_rows", delta.frame.into_view())?;
            let mut contributions = Vec::new();
            for (index, aggregate) in plan.aggregates.iter().enumerate() {
                let type_sql = lookup_accumulator_sql_type(&aggregate.value_type)
                    .ok_or_else(|| report!("unsupported lookup accumulator type"))?;
                let argument = &aggregate.argument;
                contributions.push(format!(
                    "CAST(COALESCE(SUM(CASE WHEN {weight} > 0 THEN ({argument}) END), CAST(0 AS {type_sql})) \
                       - COALESCE(SUM(CASE WHEN {weight} < 0 THEN ({argument}) END), CAST(0 AS {type_sql})) AS {type_sql}) AS \"d_value_{index}\""
                ));
                contributions.push(format!(
                    "CAST(COALESCE(SUM(CASE WHEN {weight} > 0 AND ({argument}) IS NOT NULL THEN 1 ELSE 0 END), 0) \
                       - COALESCE(SUM(CASE WHEN {weight} < 0 AND ({argument}) IS NOT NULL THEN 1 ELSE 0 END), 0) AS BIGINT) AS \"d_count_{index}\""
                ));
            }
            let delta = context
                .sql(&format!(
                    "SELECT {} FROM __ivm_lookup_delta_rows",
                    contributions.join(", ")
                ))
                .await?;
            context.register_table("__ivm_lookup_delta_contrib", delta.into_view())?;
            let old_frame = context.read_batches(old_batches)?;
            context.register_table("__ivm_lookup_state_row", old_frame.into_view())?;
            let mut select = vec!["'lookup' AS name".to_string()];
            for (index, aggregate) in plan.aggregates.iter().enumerate() {
                let type_sql = lookup_accumulator_sql_type(&aggregate.value_type)
                    .ok_or_else(|| report!("unsupported lookup accumulator type"))?;
                let value_col = quote_ident(&aggregate.value_column);
                let count_col = quote_ident(&aggregate.count_column);
                let raw_count = format!(
                    "CAST(COALESCE(s.{count_col}, 0) + COALESCE(d.\"d_count_{index}\", 0) AS BIGINT)"
                );
                let new_count = format!(
                    "CASE WHEN ({raw_count}) < 0 THEN CAST(0 AS BIGINT) ELSE {raw_count} END"
                );
                let new_value = format!(
                    "CASE WHEN ({new_count}) <= 0 THEN CAST(NULL AS {type_sql}) \
                     ELSE CAST(COALESCE(s.{value_col}, CAST(0 AS {type_sql})) \
                       + COALESCE(d.\"d_value_{index}\", CAST(0 AS {type_sql})) AS {type_sql}) END"
                );
                select.push(format!("{new_value} AS {value_col}"));
                select.push(format!("{new_count} AS {count_col}"));
            }
            let new_row = context
                .sql(&format!(
                    "SELECT {} FROM __ivm_lookup_state_row s CROSS JOIN __ivm_lookup_delta_contrib d",
                    select.join(", ")
                ))
                .await?;
            let base = new_row.select(
                plan.state_columns()
                    .iter()
                    .map(|column| column_expr(column))
                    .collect::<Vec<_>>(),
            )?;
            let ops = base
                .clone()
                .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
                .with_column(IVM_EPOCH_COLUMN, lit(epoch))?
                .union(
                    base.clone()
                        .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
                )?
                .sort_by(vec![
                    column_expr("name"),
                    column_expr(IVM_EPOCH_COLUMN),
                    column_expr(IVM_ROW_KINDS_COLUMN),
                ])?;
            commit_ids
                .extend(append_dataframe(state, &self.client, ops).await?.commit_ids);
            context.register_table("__ivm_lookup_value_src", base.into_view())?;
        } else {
            let old_frame = context.read_batches(old_batches)?;
            let selected = old_frame.select(
                plan.state_columns()
                    .iter()
                    .map(|column| column_expr(column))
                    .collect::<Vec<_>>(),
            )?;
            context.register_table("__ivm_lookup_value_src", selected.into_view())?;
        }
        let (frame, value) = self
            .evaluate_lookup_value(context, lookup, plan, "__ivm_lookup_value_src")
            .await?;
        Ok(Some((frame, value, commit_ids)))
    }

    /// Ensure a narrow `(projection keys, source primary key)` index for one
    /// group projection of a view.  A state that disappeared while the view
    /// was populated cannot be trusted: the caller must rebuild so the index
    /// is seeded from the full source.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn ensure_narrow_group_index(
        &self,
        view_id: &str,
        source: &IvmTable,
        mv: &IvmTable,
        group_keys: &[String],
        group_exprs: &[String],
        role: StateRole,
        label: &str,
        allow_populated: bool,
    ) -> Result<Option<IvmTable>> {
        if group_keys.is_empty()
            || source.primary_keys.is_empty()
            || source.primary_keys.starts_with(group_keys)
        {
            return Ok(None);
        }
        let schema = recomputed_index_schema_for(source, group_keys, group_exprs)?;
        let mut primary_keys = group_keys.to_vec();
        for column in &source.range_partition_columns {
            if source.schema.field_with_name(column).is_ok()
                && !primary_keys.contains(column)
            {
                primary_keys.push(column.clone());
            }
        }
        for key in &source.primary_keys {
            if !primary_keys.contains(key) {
                primary_keys.push(key.clone());
            }
        }
        let range_partitions = state_range_partition_columns(source, &primary_keys);
        if let Some(existing) = self.metadata().get_state(view_id, role).await? {
            let table = self.open_table_by_id(&existing.table_id).await?;
            if table.schema == schema && table.primary_keys == primary_keys {
                return Ok(Some(table));
            }
            self.metadata().unregister_state(view_id, role).await?;
            let _ = self
                .client()
                .drop_table(&table.table_name, &table.namespace)
                .await;
            if !allow_populated && !mv.current_files(self.client()).await?.is_empty() {
                return Err(report!(
                    "view {view_id} lost its {label} group index; a rebuild is required"
                )
                .attach(RebuildRequired));
            }
        } else if !allow_populated && !mv.current_files(self.client()).await?.is_empty() {
            return Err(report!(
                "view {view_id} lost its {label} group index; a rebuild is required"
            )
            .attach(RebuildRequired));
        }
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let mut options = IvmTableOptions::new(
            format!("{}__ivm_{}_index_{suffix}", mv.table_name, label),
            format!("{}__ivm_{}_index_{suffix}", mv.table_path, label),
            schema,
        )
        .with_namespace(mv.namespace.clone())
        .with_primary_keys(primary_keys)
        .with_bucket_columns(group_keys.to_vec())
        .with_cdc_column(IVM_ROW_KINDS_COLUMN)
        .with_file_format(keyed_state_file_format());
        if !range_partitions.is_empty() {
            options = options.with_range_partition_columns(range_partitions);
        }
        options.hash_bucket_num = source.hash_bucket_num.clone();
        let table = create_ivm_table(self.client(), options).await?;
        self.metadata()
            .register_state(view_id, role, &table)
            .await?;
        Ok(Some(table))
    }

    /// Apply the changed source rows to one narrow index: retract the previous
    /// group tuple of every changed primary key and insert its current tuple.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn update_narrow_group_index(
        &self,
        context: &SessionContext,
        source: &IvmTable,
        group_keys: &[String],
        group_exprs: &[String],
        index: &IvmTable,
        delta: &DataFrame,
        old: &DataFrame,
        epoch: i64,
    ) -> Result<Vec<String>> {
        let fields = index
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .filter(|name| name != IVM_ROW_KINDS_COLUMN && name != IVM_EPOCH_COLUMN)
            .collect::<Vec<_>>();
        let project = |frame: DataFrame| -> Result<DataFrame> {
            let frame = project_group_keys_frame(
                context,
                frame,
                &source.schema,
                group_keys,
                group_exprs,
            )?;
            project_frame(frame, &fields)
        };
        let old_rows = project(old.clone())?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let delta_rows = project(filter_deletes(delta.clone(), change_column(source))?)?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let mut rows = old_rows.union(delta_rows)?;
        let mut sort = index
            .primary_keys
            .iter()
            .map(|key| column_expr(key))
            .collect::<Vec<_>>();
        sort.push(column_expr(IVM_ROW_KINDS_COLUMN));
        rows = rows.sort_by(sort)?;
        let outcome = append_dataframe(index, self.client(), rows).await?;
        Ok(outcome.commit_ids)
    }

    /// The current source rows of the affected keys, resolved through one
    /// narrow index: index tuples -> source primary keys -> source rows.
    pub(super) async fn read_narrow_index_keys(
        &self,
        context: &SessionContext,
        source: &IvmTable,
        group_keys: &[String],
        index: &IvmTable,
        affected: DataFrame,
    ) -> Result<DataFrame> {
        let index_rows = self
            .lookup_source_by_join_keys_null_safe(
                context, index, affected, group_keys, group_keys, true,
            )
            .await?;
        Ok(index_rows
            .select(
                source
                    .primary_keys
                    .iter()
                    .map(|key| col(key.as_str()))
                    .collect::<Vec<_>>(),
            )?
            .distinct()?)
    }

    pub(super) async fn read_narrow_index_groups(
        &self,
        context: &SessionContext,
        source: &IvmTable,
        group_keys: &[String],
        index: &IvmTable,
        affected: DataFrame,
    ) -> Result<DataFrame> {
        let pks = self
            .read_narrow_index_keys(context, source, group_keys, index, affected)
            .await?;
        self.lookup_source_by_join_keys_null_safe(
            context,
            source,
            pks,
            &source.primary_keys,
            &source.primary_keys,
            true,
        )
        .await
    }

    /// Seed one narrow index with the full current source rows during a
    /// rebuild.
    pub(super) async fn seed_narrow_index(
        &self,
        index: &IvmTable,
        frame: DataFrame,
        epoch: i64,
    ) -> Result<Vec<String>> {
        let fields = index
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .filter(|name| name != IVM_ROW_KINDS_COLUMN && name != IVM_EPOCH_COLUMN)
            .collect::<Vec<_>>();
        let rows = project_frame(frame, &fields)?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let outcome = append_dataframe(index, self.client(), rows).await?;
        Ok(outcome.commit_ids)
    }

    async fn ensure_recomputed_index(
        &self,
        parts: &RecomputeParts<'_>,
        allow_populated: bool,
    ) -> Result<Option<IvmTable>> {
        self.ensure_narrow_group_index(
            parts.view_id,
            parts.source,
            parts.mv,
            parts.group_keys,
            parts.group_exprs,
            StateRole::RecomputedIndex,
            "recomputed",
            allow_populated,
        )
        .await
    }

    async fn update_recomputed_index(
        &self,
        context: &SessionContext,
        parts: &RecomputeParts<'_>,
        index: &IvmTable,
        delta: &DataFrame,
        old: &DataFrame,
        epoch: i64,
    ) -> Result<Vec<String>> {
        self.update_narrow_group_index(
            context,
            parts.source,
            parts.group_keys,
            parts.group_exprs,
            index,
            delta,
            old,
            epoch,
        )
        .await
    }

    async fn read_recomputed_index_groups(
        &self,
        context: &SessionContext,
        parts: &RecomputeParts<'_>,
        index: &IvmTable,
        affected: DataFrame,
    ) -> Result<DataFrame> {
        self.read_narrow_index_groups(
            context,
            parts.source,
            parts.group_keys,
            index,
            affected,
        )
        .await
    }

    async fn seed_recomputed_index(
        &self,
        index: &IvmTable,
        frame: DataFrame,
        epoch: i64,
    ) -> Result<Vec<String>> {
        self.seed_narrow_index(index, frame, epoch).await
    }
}

impl IvmRuntime {
    /// Persist a variance view spec (idempotent).
    pub async fn register_variance_view(&self, view: &VarianceView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a variance/stddev view.
    ///
    /// Welford's algorithm cannot be merged from signed deltas, so the
    /// affected groups are recomputed from their current source rows (pruned
    /// by the group keys, exactly like the value-count refresh).
    pub async fn refresh_variance(&self, view: &VarianceView) -> Result<Option<i64>> {
        self.register_variance_view(view).await?;
        variance_result_type(&aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?)?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.refresh_recomputed(&parts).await
    }

    /// Refresh a median view.
    pub async fn refresh_median(&self, view: &MedianView) -> Result<Option<i64>> {
        self.register_median_view(view).await?;
        median_result_type(&aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?)?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.refresh_recomputed(&parts).await
    }

    /// Refresh a `STRING_AGG` view by recomputing the affected groups from
    /// their current source rows.
    pub async fn refresh_string_agg(&self, view: &StringAggView) -> Result<Option<i64>> {
        self.register_string_agg_view(view).await?;
        string_agg_result_type(&aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?)?;
        if view.order_by.is_empty() {
            return Err(report!(
                "STRING_AGG view {} needs an aggregate ORDER BY",
                view.view_id
            ));
        }
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.refresh_recomputed(&parts).await
    }

    /// Rebuild a `STRING_AGG` view from the full source state.
    pub async fn rebuild_string_agg(&self, view: &StringAggView) -> Result<i64> {
        self.register_string_agg_view(view).await?;
        string_agg_result_type(&aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?)?;
        if view.order_by.is_empty() {
            return Err(report!(
                "STRING_AGG view {} needs an aggregate ORDER BY",
                view.view_id
            ));
        }
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.rebuild_recomputed(&parts).await
    }

    /// Refresh an `ARRAY_AGG` view by recomputing the affected groups from
    /// their current source rows.
    pub async fn refresh_array_agg(&self, view: &ArrayAggView) -> Result<Option<i64>> {
        self.register_array_agg_view(view).await?;
        if view.order_by.is_empty() {
            return Err(report!(
                "ARRAY_AGG view {} needs an aggregate ORDER BY",
                view.view_id
            ));
        }
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.refresh_recomputed(&parts).await
    }

    /// Rebuild an `ARRAY_AGG` view from the full source state.
    pub async fn rebuild_array_agg(&self, view: &ArrayAggView) -> Result<i64> {
        self.register_array_agg_view(view).await?;
        if view.order_by.is_empty() {
            return Err(report!(
                "ARRAY_AGG view {} needs an aggregate ORDER BY",
                view.view_id
            ));
        }
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.rebuild_recomputed(&parts).await
    }

    /// Persist an `ARRAY_AGG` view spec (idempotent).
    pub async fn register_array_agg_view(&self, view: &ArrayAggView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Persist a `STRING_AGG` view spec (idempotent).
    pub async fn register_string_agg_view(&self, view: &StringAggView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a recomputed-aggregate view (variance family or median) by
    /// recomputing the affected groups from their current source rows.
    /// One value of the global-lookup bookkeeping state (`lookup`: the
    /// previous scalar value as `f64` text; `sum`: the running total of the
    /// lookup aggregate argument).
    async fn read_lookup_state_value(
        &self,
        view_id: &str,
        name: &str,
    ) -> Result<Option<String>> {
        let Some(existing) = self
            .metadata
            .get_state(view_id, StateRole::RowScalarValues)
            .await?
        else {
            return Ok(None);
        };
        let state = self.open_table_by_id(&existing.table_id).await?;
        let context = refresh_session();
        context
            .register_table("scalar_state", Arc::new(self.table_provider(&state)))
            .map_err(|error| report!("cannot register lookup state table: {error}"))?;
        let batches = context
            .sql(&format!(
                "SELECT value FROM scalar_state WHERE name = '{name}'"
            ))
            .await
            .map_err(|error| report!("cannot read lookup state value: {error}"))?
            .collect()
            .await?;
        for batch in &batches {
            if let Some(values) = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
            {
                for row in 0..values.len() {
                    if !values.is_null(row) {
                        return Ok(Some(values.value(row).to_string()));
                    }
                }
            }
        }
        Ok(None)
    }

    /// Persist lookup bookkeeping rows (`name` -> text value) with the
    /// delete + insert pair a keyed state merge resolves, creating the state
    /// table on first use.
    async fn persist_lookup_state_rows(
        &self,
        view_id: &str,
        mv: &IvmTable,
        rows: &[(&str, Option<String>)],
        epoch: i64,
    ) -> Result<Vec<String>> {
        let state = match self
            .metadata
            .get_state(view_id, StateRole::RowScalarValues)
            .await?
        {
            Some(existing) => self.open_table_by_id(&existing.table_id).await?,
            None => {
                let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
                let schema = Arc::new(Schema::new(vec![
                    Field::new("name", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                    Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
                    Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
                ]));
                let mut options = IvmTableOptions::new(
                    format!("{}__ivm_lookup_scalar_{suffix}", mv.table_name),
                    format!("{}__ivm_lookup_scalar_{suffix}", mv.table_path),
                    schema,
                )
                .with_namespace(mv.namespace.clone())
                .with_domain(mv.domain.clone())
                .with_creator(mv.creator.clone())
                .with_primary_keys(vec!["name".to_string()])
                .with_cdc_column(IVM_ROW_KINDS_COLUMN)
                .with_file_format(crate::table::keyed_state_file_format());
                options.hash_bucket_num = mv.hash_bucket_num.clone();
                let table = create_ivm_table(&self.client, options).await?;
                self.metadata
                    .register_state(view_id, StateRole::RowScalarValues, &table)
                    .await?;
                table
            }
        };
        let context = refresh_session();
        // Column order must match the state table schema (the writer casts
        // batches positionally): name, value, rowKinds, __ivm_epoch.
        let selects = rows
            .iter()
            .map(|(name, value)| match value {
                Some(value) => format!(
                    "SELECT {} AS name, {} AS value",
                    super::sql_literal(name),
                    super::sql_literal(value)
                ),
                None => {
                    format!(
                        "SELECT {} AS name, CAST(NULL AS VARCHAR) AS value",
                        super::sql_literal(name)
                    )
                }
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        let base = context
            .sql(&selects)
            .await
            .map_err(|error| report!("cannot build lookup state rows: {error}"))?;
        let ops = base
            .clone()
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?
            .union(
                base.with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                    .with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
            )?
            .sort_by(vec![
                column_expr("name"),
                column_expr(IVM_EPOCH_COLUMN),
                column_expr(IVM_ROW_KINDS_COLUMN),
            ])?;
        let outcome = append_dataframe(&state, &self.client, ops).await?;
        Ok(outcome.commit_ids)
    }

    /// Read the persisted lookup value as a typed scalar (NULL/missing is
    /// `None`).
    async fn read_lookup_state_scalar(
        &self,
        view_id: &str,
        name: &str,
        data_type: &DataType,
    ) -> Result<Option<ScalarValue>> {
        let Some(text) = self.read_lookup_state_value(view_id, name).await? else {
            return Ok(None);
        };
        Ok(decode_scalar_state_value(&text, data_type))
    }

    /// Evaluate a lookup aggregate over a raw lookup frame without
    /// registering the `lookup` table.  Used to decide the shrinking
    /// restricted plan for a full-scan lookup.
    async fn evaluate_lookup_value_from_frame(
        &self,
        context: &SessionContext,
        parts: &RecomputeParts<'_>,
        frame: &DataFrame,
    ) -> Result<Option<(DataFrame, ScalarValue)>> {
        let Some(lookup) = &parts.lookup else {
            return Ok(None);
        };
        context.register_table("__ivm_lookup_plan_src", frame.clone().into_view())?;
        let from = if !lookup.table.primary_keys.is_empty() {
            format!(
                "__ivm_lookup_plan_src where {}{}",
                source_delete_filter(
                    "__ivm_lookup_plan_src",
                    change_column(lookup.table)
                ),
                filter_clause(lookup.filter),
            )
        } else {
            format!("__ivm_lookup_plan_src{}", filter_where(lookup.filter))
        };
        let sql = format!(
            "SELECT ({}) AS {} FROM {from}",
            lookup.aggregate,
            quote_ident(lookup.column)
        );
        let result = async {
            let frame = context.sql(&sql).await?;
            let schema = Arc::new(frame.schema().as_arrow().clone());
            let batches = frame.collect().await?;
            let value = batches
                .iter()
                .find_map(|batch| {
                    (batch.num_rows() > 0)
                        .then(|| ScalarValue::try_from_array(batch.column(0), 0).ok())
                        .flatten()
                })
                .unwrap_or(ScalarValue::try_from(schema.field(0).data_type())?);
            let frame = if batches.is_empty() {
                dataframe(context, Vec::new(), &schema)?
            } else {
                context.read_batches(batches)?
            };
            Ok::<_, rootcause::Report>((frame, value))
        }
        .await;
        let _ = context.deregister_table("__ivm_lookup_plan_src");
        result.map(Some)
    }

    /// Build the restricted MV frame and updated affected keys for a shrinking
    /// global lookup.  The chosen `lookup` frame must already be registered.
    async fn restricted_lookup_mv_frame(
        &self,
        context: &SessionContext,
        parts: &RecomputeParts<'_>,
        affected: &DataFrame,
        key_exprs: &[Expr],
    ) -> Result<(DataFrame, DataFrame)> {
        let mv_now = self.current_table_frame(context, parts.mv)?;
        let mut affected = affected.clone();
        let mut narrowed = false;
        let mut restricted_mv_frame = None;
        if let Some(having) = parts.having {
            context.register_table("__ivm_mv_scan", mv_now.clone().into_view())?;
            context
                .register_table("__ivm_affected_keys", affected.clone().into_view())?;
            let key_condition =
                key_join_condition_null_safe(STORED_ALIAS, "a", parts.group_keys);
            let sql = format!(
                "SELECT {STORED_ALIAS}.*, CASE WHEN NOT COALESCE(({having}), false) THEN true ELSE false END AS \"__ivm_having_fails\" \
                 FROM __ivm_mv_scan {STORED_ALIAS} CROSS JOIN lookup l \
                 WHERE NOT COALESCE(({having}), false) OR EXISTS ( \
                     SELECT 1 FROM __ivm_affected_keys a WHERE {key_condition})"
            );
            if let Ok(candidates) = context.sql(&sql).await {
                let schema = Arc::new(candidates.schema().as_arrow().clone());
                if let Ok(batches) = candidates.collect().await
                    && let Ok(materialized) =
                        materialize_batches(context, batches, &schema)
                {
                    let failing = materialized
                        .clone()
                        .filter(column_expr("__ivm_having_fails").eq(lit(true)))?
                        .select(key_exprs.to_vec())?
                        .distinct()?;
                    affected = affected.union(failing)?.distinct()?;
                    let mv_columns = parts
                        .mv
                        .schema
                        .fields()
                        .iter()
                        .map(|field| column_expr(field.name()))
                        .collect::<Vec<_>>();
                    restricted_mv_frame = Some(materialized.select(mv_columns)?);
                    narrowed = true;
                }
            }
        }
        if !narrowed {
            let mv_keys = mv_now.clone().select(key_exprs.to_vec())?.distinct()?;
            affected = affected.union(mv_keys)?.distinct()?;
            restricted_mv_frame = Some(mv_now);
        }
        Ok((restricted_mv_frame.expect("restricted MV frame"), affected))
    }

    pub(super) async fn refresh_recomputed(
        &self,
        parts: &RecomputeParts<'_>,
    ) -> Result<Option<i64>> {
        let window = self
            .collect_source_window_for_filter(parts.view_id, parts.source, parts.filter)
            .await?;
        let lookup_window = match &parts.lookup {
            Some(lookup) => Some(
                self.collect_source_window(parts.view_id, lookup.table)
                    .await?,
            ),
            None => None,
        };
        let lookup_changed = lookup_window
            .as_ref()
            .is_some_and(|window| !window.added_files.is_empty());
        // A pending-epoch replay may already have persisted the new lookup
        // threshold; do not use it as the pre-window value for restricted
        // pruning.
        let replaying =
            window.barrier || lookup_window.as_ref().is_some_and(|window| window.barrier);
        if window.added_files.is_empty() && !lookup_changed {
            return Ok(None);
        }
        let index = self.ensure_recomputed_index(parts, false).await?;
        let mut identity = window.identity.clone();
        if let Some(lookup_window) = &lookup_window {
            identity.extend(lookup_window.identity.iter().cloned());
        }
        let record = match self
            .begin_window(parts.view_id, &identity, parts.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(parts.view_id, window.cursors).await?;
                if let Some(lookup_window) = lookup_window {
                    self.advance_cursors(parts.view_id, lookup_window.cursors)
                        .await?;
                }
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        if parts.group_keys.is_empty() {
            // A global aggregate has no groups to prune and its MV is a
            // single row without a primary key, so the aggregate is
            // recomputed over the current source and the MV is rewritten
            // wholesale.
            let context = refresh_session_local();
            context.register_table("src", Arc::new(self.table_provider(parts.source)))?;
            if let Some(lookup) = &parts.lookup {
                context.register_table(
                    "lookup",
                    Arc::new(self.table_provider(lookup.table)),
                )?;
            }
            parts.mv.truncate(&self.client).await?;
            let sql = recompute_global_sql(parts, epoch);
            let frame = context.sql(&sql).await?;
            let outcome = append_dataframe(parts.mv, &self.client, frame).await?;
            commit_ids.extend(outcome.commit_ids);
            let mv_versions = output_partition_versions(&self.client, parts.mv).await?;
            self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
                .await?;
            self.advance_cursors(parts.view_id, window.cursors).await?;
            if let Some(lookup_window) = lookup_window {
                self.advance_cursors(parts.view_id, lookup_window.cursors)
                    .await?;
            }
            return Ok(Some(epoch));
        }

        let context = refresh_session_local();
        let delta = project_group_keys_frame(
            &context,
            self.groups_table_frame(&context, parts.source, window.added_files.clone())?,
            &parts.source.schema,
            parts.group_keys,
            parts.group_exprs,
        )?;
        let keyed = !parts.source.primary_keys.is_empty();
        // The unprojected before image: the global lookup accumulator needs
        // the aggregate argument columns, which the group-key projection
        // below drops.
        let old_raw = if keyed {
            // Read only the old rows of the changed primary keys instead of
            // the whole before image; the affected groups are exactly the
            // groups of these rows plus the delta.
            let key_exprs = parts
                .source
                .primary_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();
            let contribution = delta.clone().select(key_exprs)?.distinct()?;
            Some(
                self.lookup_source_before_by_pks(
                    &context,
                    parts.source,
                    &window,
                    contribution,
                )
                .await?,
            )
        } else {
            None
        };
        let mut old_frame = match &old_raw {
            Some(old) => project_group_keys_frame(
                &context,
                old.clone(),
                &parts.source.schema,
                parts.group_keys,
                parts.group_exprs,
            )?,
            None => dataframe(&context, Vec::new(), &parts.source.schema)?,
        };
        // A global lookup re-evaluates all groups and reuses the old affected
        // groups in several frames (index update, HAVING probe, source read).
        // Materialize the window-sized before image once instead of running
        // its keyed source lookup per reference.
        if keyed
            && parts
                .lookup
                .as_ref()
                .is_some_and(|lookup| lookup.join_keys.is_empty())
        {
            let schema = Arc::new(old_frame.schema().as_arrow().clone());
            let batches = old_frame.collect().await?;
            old_frame = materialize_batches(&context, batches, &schema)?;
        }
        if let Some(index) = &index {
            commit_ids.extend(
                self.update_recomputed_index(
                    &context, parts, index, &delta, &old_frame, epoch,
                )
                .await?,
            );
        }
        context.register_table("delta", delta.clone().into_view())?;
        let lookup_delta = match (&parts.lookup, &lookup_window) {
            (Some(lookup), Some(lookup_window))
                if !lookup_window.added_files.is_empty() =>
            {
                let frame = self.groups_table_frame(
                    &context,
                    lookup.table,
                    lookup_window.added_files.clone(),
                )?;
                project_lookup_keys(frame, lookup)?
            }
            _ => None,
        };
        let key_exprs = parts
            .group_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let mut affected = delta
            .clone()
            .select(key_exprs.clone())?
            .distinct()?
            .union(old_frame.clone().select(key_exprs.clone())?.distinct()?)?
            .distinct()?;
        if let Some(lookup_delta) = &lookup_delta {
            affected = affected.union(lookup_delta.clone())?.distinct()?;
        }
        let global_lookup_changed = lookup_changed
            && parts
                .lookup
                .as_ref()
                .is_some_and(|lookup| lookup.join_keys.is_empty());
        // Maintain the global lookup aggregate from its typed accumulator
        // state when the shape is decomposable, avoiding a full scan of the
        // lookup source on every refresh (and when only the source changed).
        let mut shared_source_frame: Option<DataFrame> = None;
        let mut lookup_plan: Option<LookupRefreshPlan> = None;
        let mut lookup_new_value: Option<ScalarValue> = None;
        let mut restricted_candidate = false;
        if let Some(lookup) = &parts.lookup {
            let mut precomputed = None;
            if lookup.join_keys.is_empty()
                && let Some(plan) = lookup_accumulator_plan(lookup)?
                && let Some(state) = self
                    .ensure_lookup_accumulator_state(parts, &plan, false)
                    .await?
                && let Some((frame, value, ids)) = self
                    .incremental_lookup_value(
                        &context,
                        lookup,
                        &plan,
                        &state,
                        lookup_window.as_ref(),
                        epoch,
                    )
                    .await?
            {
                precomputed = Some((frame, value, ids));
            }
            let mut full_scan_frame: Option<DataFrame> = None;
            if precomputed.is_none() {
                let rows = if global_lookup_changed
                    || lookup.join_keys.is_empty()
                    || !lookup
                        .join_keys
                        .iter()
                        .all(|key| parts.group_keys.contains(key))
                {
                    self.current_table_frame(&context, lookup.table)?
                } else {
                    let contribution = affected
                        .clone()
                        .select(
                            lookup
                                .join_keys
                                .iter()
                                .map(|key| col(key.as_str()))
                                .collect::<Vec<_>>(),
                        )?
                        .distinct()?;
                    self.lookup_source_by_join_keys(
                        &context,
                        lookup.table,
                        contribution,
                        lookup.join_keys,
                        lookup_right_keys(lookup),
                        true,
                    )
                    .await?
                };
                if lookup.table.table_id == parts.source.table_id {
                    shared_source_frame = Some(rows.clone());
                }
                full_scan_frame = Some(rows);
            }
            let mut precomputed_frame = precomputed;
            let mut observed_value: Option<ScalarValue> = precomputed_frame
                .as_ref()
                .map(|(_, value, _)| value.clone());
            if !replaying
                && global_lookup_changed
                && parts.group_exprs.is_empty()
                && index.is_some()
                && lookup.decreasing
            {
                let evaluated = if let Some((frame, value, _)) = &precomputed_frame {
                    Some((frame.clone(), value.clone()))
                } else if let Some(frame) = &full_scan_frame {
                    self.evaluate_lookup_value_from_frame(&context, parts, frame)
                        .await?
                } else {
                    None
                };
                if let Some((value_frame, value)) = evaluated {
                    observed_value = Some(value.clone());
                    let value_type = value_frame.schema().field(0).data_type().clone();
                    let old_value = self
                        .read_lookup_state_scalar(parts.view_id, "lookup", &value_type)
                        .await?;
                    let shrinking = match (&old_value, &value) {
                        (Some(old), new) if !new.is_null() => matches!(
                            new.partial_cmp(old),
                            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                        ),
                        _ => false,
                    };
                    if shrinking {
                        if precomputed_frame.is_none() {
                            precomputed_frame = Some((value_frame, value, Vec::new()));
                        }
                        restricted_candidate = true;
                    }
                }
            }
            lookup_new_value = observed_value;
            let plan = if let Some((frame, value, commit_ids)) = precomputed_frame {
                LookupRefreshPlan::Precomputed {
                    frame,
                    value,
                    commit_ids,
                }
            } else {
                LookupRefreshPlan::FullScan {
                    frame: full_scan_frame.expect("lookup frame planned"),
                }
            };
            lookup_plan = Some(plan);
        }
        // Register the chosen lookup frame exactly once; later planning and
        // execution read this registration.
        if let Some(plan) = &lookup_plan {
            context.register_table("lookup", plan.frame().clone().into_view())?;
        }
        if let Some(frame) = lookup_delta {
            context.register_table("lookup_delta", frame.into_view())?;
        }
        if restricted_candidate && let Some(plan) = lookup_plan.take() {
            match plan {
                LookupRefreshPlan::Precomputed {
                    frame,
                    value,
                    commit_ids: plan_ids,
                } => {
                    let (mv_frame, updated_affected) = self
                        .restricted_lookup_mv_frame(
                            &context, parts, &affected, &key_exprs,
                        )
                        .await?;
                    affected = updated_affected;
                    lookup_plan = Some(LookupRefreshPlan::Restricted {
                        frame,
                        value,
                        commit_ids: plan_ids,
                        mv_frame,
                    });
                }
                other => lookup_plan = Some(other),
            }
        }
        if let Some(plan) = &lookup_plan {
            commit_ids.extend(plan.commit_ids().iter().cloned());
            if let Some(value) = plan.value() {
                lookup_new_value = Some(value.clone());
            }
        }
        if keyed {
            context.register_table("old", old_frame.clone().into_view())?;
        }
        let precomputed_lookup = lookup_plan
            .as_ref()
            .is_some_and(LookupRefreshPlan::precomputed);
        let restricted_mv_frame = lookup_plan
            .as_ref()
            .and_then(LookupRefreshPlan::restricted_mv_frame)
            .cloned();
        let restricted_source =
            precomputed_lookup && restricted_mv_frame.is_some() && index.is_some();
        let src = if !parts.group_keys.is_empty()
            && (!global_lookup_changed || restricted_source)
        {
            if let Some(index) = &index {
                self.read_recomputed_index_groups(
                    &context,
                    parts,
                    index,
                    affected.clone(),
                )
                .await?
            } else if parts.group_exprs.is_empty()
                && parts.source.primary_keys.starts_with(parts.group_keys)
            {
                self.lookup_source_by_join_keys(
                    &context,
                    parts.source,
                    affected.clone(),
                    parts.group_keys,
                    parts.group_keys,
                    true,
                )
                .await?
            } else {
                self.current_table_frame(&context, parts.source)?
            }
        } else {
            match shared_source_frame.take() {
                Some(frame) => frame,
                None => self.current_table_frame(&context, parts.source)?,
            }
        };
        // A narrowed global-lookup refresh runs a small affected-key source
        // read.  The refresh SQL references `src` from several CTEs (affected
        // keys, group aggregate, retained/insert comparisons), so a lazy
        // keyed lookup there is executed once per reference and per batch.
        // Materialize the bounded affected source rows once; the SQL then
        // reuses the in-memory batches.
        let src = if restricted_source {
            let schema = Arc::new(src.schema().as_arrow().clone());
            let batches = src.collect().await?;
            materialize_batches(&context, batches, &schema)?
        } else {
            src
        };
        let src = project_group_keys_frame(
            &context,
            src,
            &parts.source.schema,
            parts.group_keys,
            parts.group_exprs,
        )?;
        context.register_table("src", src.into_view())?;
        let mv = if !parts.group_keys.is_empty() && !global_lookup_changed {
            self.lookup_source_by_join_keys_null_safe(
                &context,
                parts.mv,
                affected.clone(),
                parts.group_keys,
                parts.group_keys,
                true,
            )
            .await?
        } else {
            match restricted_mv_frame {
                Some(frame) => frame,
                None => self.current_table_frame(&context, parts.mv)?,
            }
        };
        context.register_table("mv", mv.into_view())?;
        let frame = context
            .sql(&recompute_refresh_sql_with_lookup(
                parts,
                epoch,
                lookup_changed,
                precomputed_lookup,
            ))
            .await?;
        // The plan and its streaming readers are no longer needed: drop the
        // session before the metadata commit so no reader task/pooled
        // connection is still alive when we ask for a commit connection.
        drop(context);
        if let Some(value) = lookup_new_value.as_ref()
            && global_lookup_changed
            && parts
                .lookup
                .as_ref()
                .is_some_and(|lookup| lookup.decreasing)
        {
            commit_ids.extend(
                self.persist_lookup_state_rows(
                    parts.view_id,
                    parts.mv,
                    &[("lookup", encode_scalar_state_value(value))],
                    epoch,
                )
                .await?,
            );
        }
        let outcome = append_dataframe(parts.mv, &self.client, frame).await?;
        commit_ids.extend(outcome.commit_ids);

        self.checkpoint_epoch_states(&record).await?;
        let mv_versions = output_partition_versions(&self.client, parts.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(parts.view_id, window.cursors).await?;
        if let Some(lookup_window) = lookup_window {
            self.advance_cursors(parts.view_id, lookup_window.cursors)
                .await?;
        }
        Ok(Some(epoch))
    }

    /// Rebuild a variance view from the full source state.
    pub async fn rebuild_variance(&self, view: &VarianceView) -> Result<i64> {
        self.register_variance_view(view).await?;
        variance_result_type(&aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?)?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.rebuild_recomputed(&parts).await
    }

    /// Rebuild a median view from the full source state.
    pub async fn rebuild_median(&self, view: &MedianView) -> Result<i64> {
        self.register_median_view(view).await?;
        median_result_type(&aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?)?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.rebuild_recomputed(&parts).await
    }

    /// Rebuild a recomputed-aggregate view from the full source state.
    pub(super) async fn rebuild_recomputed(
        &self,
        parts: &RecomputeParts<'_>,
    ) -> Result<i64> {
        self.metadata
            .set_view_status(parts.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(parts.view_id).await?;
        self.metadata.delete_cursors(parts.view_id).await?;
        parts.mv.truncate(&self.client).await?;
        // The persisted lookup value belongs to the previous definition;
        // the next incremental refresh re-observes and stores a fresh one.
        if let Some(existing) = self
            .metadata
            .get_state(parts.view_id, StateRole::RowScalarValues)
            .await?
        {
            let state = self.open_table_by_id(&existing.table_id).await?;
            state.truncate(&self.client).await?;
        }
        let index = self.ensure_recomputed_index(parts, true).await?;
        if let Some(index) = &index {
            index.truncate(self.client()).await?;
        }

        let baseline = self
            .source_baseline_for_filter(parts.source, parts.filter)
            .await?;
        // The lookup source is a watched input too: seed from its rebuild
        // snapshot and advance its cursor with the main source, or the first
        // incremental refresh replays the historical files and double-counts
        // the additive lookup accumulator.
        let lookup_baseline = match &parts.lookup {
            Some(lookup) => Some(
                self.source_baseline_for_filter(lookup.table, lookup.filter)
                    .await?,
            ),
            None => None,
        };
        let mut to_versions = baseline.to_versions.clone();
        let mut cursors = baseline.cursors.clone();
        if let Some(lookup_baseline) = &lookup_baseline {
            to_versions.extend(lookup_baseline.to_versions.iter().cloned());
            cursors.extend(lookup_baseline.cursors.iter().cloned());
        }
        let mv_versions_before =
            output_partition_versions(&self.client, parts.mv).await?;
        let record = match self
            .metadata
            .begin_epoch(
                parts.view_id,
                &format!("rebuild:{generation}"),
                &to_versions,
                &mv_versions_before,
            )
            .await?
        {
            BeginEpoch::Committed(record) => {
                self.advance_cursors(parts.view_id, cursors).await?;
                self.metadata
                    .set_view_status(parts.view_id, "active")
                    .await?;
                return Ok(record.epoch);
            }
            BeginEpoch::Created(record) | BeginEpoch::Pending(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        if parts.group_keys.is_empty() {
            // A global aggregate is recomputed over the baseline into the
            // single MV row.
            let context = refresh_session_local();
            context.register_table(
                "src",
                Arc::new(
                    self.table_provider_groups(parts.source, baseline.groups.clone()),
                ),
            )?;
            if let Some(lookup) = &parts.lookup {
                let groups = lookup_baseline
                    .as_ref()
                    .map(|baseline| baseline.groups.clone())
                    .unwrap_or_default();
                context.register_table(
                    "lookup",
                    Arc::new(self.table_provider_groups(lookup.table, groups)),
                )?;
            }
            let sql = recompute_global_sql(parts, epoch);
            let frame = context.sql(&sql).await?;
            // The plan and its streaming readers are no longer needed: drop the
            // session before the metadata commit so no reader task/pooled
            // connection is still alive when we ask for a commit connection.
            drop(context);
            let outcome = append_dataframe(parts.mv, &self.client, frame).await?;
            commit_ids.extend(outcome.commit_ids);
            let mv_versions = output_partition_versions(&self.client, parts.mv).await?;
            self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
                .await?;
            self.advance_cursors(parts.view_id, cursors).await?;
            return Ok(epoch);
        }

        let context = refresh_session_local();
        let frame =
            self.groups_table_frame(&context, parts.source, baseline.groups.clone())?;
        let frame = project_group_keys_frame(
            &context,
            frame,
            &parts.source.schema,
            parts.group_keys,
            parts.group_exprs,
        )?;
        if let Some(index) = &index {
            commit_ids.extend(
                self.seed_recomputed_index(index, frame.clone(), epoch)
                    .await?,
            );
        }
        context.register_table("src", frame.into_view())?;
        let mut lookup_accumulator_initial_value: Option<ScalarValue> = None;
        if let Some(lookup) = &parts.lookup {
            let groups = lookup_baseline
                .as_ref()
                .map(|baseline| baseline.groups.clone())
                .unwrap_or_default();
            context.register_table(
                "lookup",
                Arc::new(self.table_provider_groups(lookup.table, groups.clone())),
            )?;
            if lookup.join_keys.is_empty()
                && let Some(plan) = lookup_accumulator_plan(lookup)?
                && let Some(state) = self
                    .ensure_lookup_accumulator_state(parts, &plan, true)
                    .await?
            {
                let (ids, value) = self
                    .initialize_lookup_accumulator(lookup, &plan, &state, &groups, epoch)
                    .await?;
                commit_ids.extend(ids);
                lookup_accumulator_initial_value = Some(value);
            }
        }
        let frame = context.sql(&recompute_rebuild_sql(parts, epoch)).await?;
        drop(context);
        if let Some(value) = lookup_accumulator_initial_value.as_ref() {
            commit_ids.extend(
                self.persist_lookup_state_rows(
                    parts.view_id,
                    parts.mv,
                    &[("lookup", encode_scalar_state_value(value))],
                    epoch,
                )
                .await?,
            );
        }
        let outcome = append_dataframe(parts.mv, &self.client, frame).await?;
        commit_ids.extend(outcome.commit_ids);

        let mv_versions = output_partition_versions(&self.client, parts.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(parts.view_id, cursors).await?;
        self.metadata
            .set_view_status(parts.view_id, "active")
            .await?;
        Ok(epoch)
    }

    /// Persist a median view spec (idempotent).
    /// Persist a boolean aggregate view spec (idempotent).
    pub async fn register_bool_agg_view(&self, view: &BoolAggView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a `BOOL_AND`/`BOOL_OR` view.
    pub async fn refresh_bool_agg(&self, view: &BoolAggView) -> Result<Option<i64>> {
        self.register_bool_agg_view(view).await?;
        bool_agg_result_type(&aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?)?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.refresh_recomputed(&parts).await
    }

    /// Rebuild a `BOOL_AND`/`BOOL_OR` view from the full source state.
    pub async fn rebuild_bool_agg(&self, view: &BoolAggView) -> Result<i64> {
        self.register_bool_agg_view(view).await?;
        bool_agg_result_type(&aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?)?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.rebuild_recomputed(&parts).await
    }

    /// Persist an approximate-distinct view spec (idempotent).
    pub async fn register_approx_distinct_view(
        &self,
        view: &ApproxDistinctView,
    ) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh an `APPROX_DISTINCT` view.
    pub async fn refresh_approx_distinct(
        &self,
        view: &ApproxDistinctView,
    ) -> Result<Option<i64>> {
        self.register_approx_distinct_view(view).await?;
        aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.refresh_recomputed(&parts).await
    }

    /// Rebuild an `APPROX_DISTINCT` view from the full source state.
    pub async fn rebuild_approx_distinct(
        &self,
        view: &ApproxDistinctView,
    ) -> Result<i64> {
        self.register_approx_distinct_view(view).await?;
        aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.rebuild_recomputed(&parts).await
    }

    /// Persist an approximate-percentile view spec (idempotent).
    pub async fn register_approx_percentile_view(
        &self,
        view: &ApproxPercentileView,
    ) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh an `APPROX_PERCENTILE_CONT` view.
    pub async fn refresh_approx_percentile(
        &self,
        view: &ApproxPercentileView,
    ) -> Result<Option<i64>> {
        self.register_approx_percentile_view(view).await?;
        aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.refresh_recomputed(&parts).await
    }

    /// Rebuild an `APPROX_PERCENTILE_CONT` view from the full source state.
    pub async fn rebuild_approx_percentile(
        &self,
        view: &ApproxPercentileView,
    ) -> Result<i64> {
        self.register_approx_percentile_view(view).await?;
        aggregate_value_type(
            &view.source.schema,
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
        )?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.rebuild_recomputed(&parts).await
    }

    /// Persist a computed-aggregate view spec (idempotent).
    pub async fn register_computed_agg_view(&self, view: &ComputedAggView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a computed-aggregate view.
    pub async fn refresh_computed_agg(
        &self,
        view: &ComputedAggView,
    ) -> Result<Option<i64>> {
        self.register_computed_agg_view(view).await?;
        validate_computed_agg_view(view)?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.refresh_recomputed(&parts).await
    }

    /// Rebuild a computed-aggregate view from the full source state.
    pub async fn rebuild_computed_agg(&self, view: &ComputedAggView) -> Result<i64> {
        self.register_computed_agg_view(view).await?;
        validate_computed_agg_view(view)?;
        let parts = view.parts();
        validate_recompute_view(&parts)?;
        self.rebuild_recomputed(&parts).await
    }

    pub async fn register_median_view(&self, view: &MedianView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Persist a multi-aggregate view spec (idempotent).
    pub async fn register_multi_agg_view(&self, view: &MultiAggView) -> Result<()> {
        let mut tables = vec![(StateRole::Mv, &view.mv)];
        if let Some(state) = &view.state {
            tables.push((StateRole::State, state));
        }
        self.register_state_tables(&view.view_id, &tables).await?;
        let spec = serde_json::to_value(view.to_spec()?)?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Whether a multi-aggregate view can use the keyed accumulator state.
    fn multi_agg_state_eligible(view: &MultiAggView) -> bool {
        view.state.is_some()
            && view.group_exprs.is_empty()
            && view.having.is_none()
            && view.having_lookup.is_none()
            && !view.source.primary_keys.is_empty()
            && view.aggregates.iter().all(|(call, _, _)| {
                let call = call.trim();
                call.get(..4)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SUM("))
                    && call.ends_with(')')
                    && {
                        let expression = &call[4..call.len() - 1];
                        let expression = expression.trim();
                        !expression.is_empty()
                            && !expression.to_ascii_uppercase().contains("DISTINCT")
                    }
            })
    }

    /// Refresh a multi-aggregate view from the affected groups.
    pub async fn refresh_multi_agg(&self, view: &MultiAggView) -> Result<Option<i64>> {
        self.register_multi_agg_view(view).await?;
        validate_multi_agg_view(view)?;
        if view.mv_state {
            return self.refresh_multi_agg_state(view, &view.mv).await;
        }
        if let Some(existing) = self
            .metadata
            .get_state(&view.view_id, StateRole::MultiAggRows)
            .await?
        {
            let state = self.open_table_by_id(&existing.table_id).await?;
            return self.refresh_multi_agg_rows(view, &state).await;
        }
        if Self::multi_agg_state_eligible(view)
            && let Some(state) = &view.state
        {
            return self.refresh_multi_agg_state(view, state).await;
        }
        let parts = view.parts()?;
        validate_recompute_view(&parts)?;
        self.refresh_recomputed(&parts).await
    }

    fn bootstrap_state_batch(
        batch: &RecordBatch,
        schema: &SchemaRef,
        group_keys: &[String],
        epoch: i64,
    ) -> DataFusionResult<RecordBatch> {
        let num_rows = batch.num_rows();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let name = field.name();
            let array: ArrayRef = if name == IVM_GROUP_ROW_COLUMN
                || group_keys.iter().any(|key| key == name)
            {
                batch.column_by_name(name).cloned().ok_or_else(|| {
                    DataFusionError::Execution(format!("missing {name}"))
                })?
            } else if name == IVM_ROW_COUNT_COLUMN {
                batch
                    .column_by_name("__ivm_delta_rows")
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Execution("missing __ivm_delta_rows".to_string())
                    })?
            } else if name == IVM_ROW_KINDS_COLUMN {
                Arc::new(StringArray::from(vec!["insert"; num_rows]))
            } else if name == IVM_EPOCH_COLUMN {
                Arc::new(Int64Array::from(vec![epoch; num_rows]))
            } else {
                let source = format!("__ivm_d_{name}");
                let array = batch.column_by_name(&source).cloned().ok_or_else(|| {
                    DataFusionError::Execution(format!("missing {source}"))
                })?;
                arrow::compute::cast(&array, field.data_type())
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?
            };
            columns.push(array);
        }
        RecordBatch::try_new(schema.clone(), columns)
            .map_err(|error| DataFusionError::Execution(error.to_string()))
    }

    fn bootstrap_mv_batch(
        batch: &RecordBatch,
        schema: &SchemaRef,
        group_keys: &[String],
        indicators: &[MvStateIndicator],
        averages: &[MvStateAverage],
        measure_columns: &[String],
        sum_counts: &[MvStateSumCount],
        epoch: i64,
    ) -> DataFusionResult<RecordBatch> {
        let num_rows = batch.num_rows();
        let rows = batch.column_by_name("__ivm_delta_rows").ok_or_else(|| {
            DataFusionError::Execution("missing __ivm_delta_rows".to_string())
        })?;
        let rows = rows.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
            DataFusionError::Execution("__ivm_delta_rows is not bigint".to_string())
        })?;
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let name = field.name();
            let array: ArrayRef = if group_keys.iter().any(|key| key == name) {
                batch.column_by_name(name).cloned().ok_or_else(|| {
                    DataFusionError::Execution(format!("missing {name}"))
                })?
            } else if name == IVM_ROW_COUNT_COLUMN {
                batch
                    .column_by_name("__ivm_delta_rows")
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Execution("missing __ivm_delta_rows".to_string())
                    })?
            } else if name == IVM_ROW_KINDS_COLUMN {
                Arc::new(StringArray::from(vec!["insert"; num_rows]))
            } else if name == IVM_EPOCH_COLUMN {
                Arc::new(Int64Array::from(vec![epoch; num_rows]))
            } else if let Some(indicator) = indicators
                .iter()
                .find(|indicator| indicator.output == *name)
            {
                let count = batch
                    .column_by_name(&format!("__ivm_d_{}", indicator.count_column))
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "missing __ivm_d_{}",
                            indicator.count_column
                        ))
                    })?;
                super::keyed_plan::indicator_value(count, rows.values(), indicator.kind)?
            } else if let Some(average) =
                averages.iter().find(|average| average.output == *name)
            {
                let sum = batch
                    .column_by_name(&format!("__ivm_d_{}", average.sum_column))
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "missing __ivm_d_{}",
                            average.sum_column
                        ))
                    })?;
                let count = batch
                    .column_by_name(&format!("__ivm_d_{}", average.count_column))
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "missing __ivm_d_{}",
                            average.count_column
                        ))
                    })?;
                super::keyed_plan::avg_value(sum, count, field.data_type())?
            } else if let Some(indicator) = indicators
                .iter()
                .find(|indicator| indicator.count_column == *name)
            {
                batch
                    .column_by_name(&format!("__ivm_d_{}", indicator.count_column))
                    .cloned()
                    .ok_or_else(|| {
                        DataFusionError::Execution(format!(
                            "missing __ivm_d_{}",
                            indicator.count_column
                        ))
                    })?
            } else {
                let source = format!("__ivm_d_{name}");
                let array = batch.column_by_name(&source).cloned().ok_or_else(|| {
                    DataFusionError::Execution(format!("missing {source}"))
                })?;
                let array = arrow::compute::cast(&array, field.data_type())
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?;
                if measure_columns.iter().any(|measure| measure == name)
                    && let Some(sum_count) = sum_counts
                        .iter()
                        .find(|sum_count| sum_count.output == *name)
                {
                    let count = batch
                        .column_by_name(&format!("__ivm_d_{}", sum_count.count_column))
                        .ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "missing __ivm_d_{}",
                                sum_count.count_column
                            ))
                        })?;
                    super::keyed_plan::finalize_sum(array, count, field.data_type())?
                } else {
                    array
                }
            };
            columns.push(array);
        }
        RecordBatch::try_new(schema.clone(), columns)
            .map_err(|error| DataFusionError::Execution(error.to_string()))
    }

    /// Build per-bucket reader filters for primary-key values.
    fn bucket_filters_for_values(
        column: &str,
        values: &[ScalarValue],
        bucket_num: u32,
    ) -> Result<std::collections::HashMap<u32, Vec<Expr>>> {
        let mut buckets: std::collections::HashMap<u32, Vec<ScalarValue>> =
            (0..bucket_num).map(|bucket| (bucket, Vec::new())).collect();
        for value in values {
            let bucket = lakesoul_io::helpers::compute_scalar_hash(value) % bucket_num;
            buckets.entry(bucket).or_default().push(value.clone());
        }
        Ok(buckets
            .into_iter()
            .map(|(bucket, values)| {
                let filter = if values.is_empty() {
                    Vec::new()
                } else {
                    vec![
                        col(column).in_list(values.into_iter().map(lit).collect(), false),
                    ]
                };
                (bucket, filter)
            })
            .collect())
    }

    /// Build a source PK filter from a bounded batch of key values.
    fn source_key_filters(
        primary_key: &str,
        values: &[ScalarValue],
    ) -> DataFusionResult<Vec<Expr>> {
        let list = values.iter().cloned().map(lit).collect::<Vec<_>>();
        if list.is_empty() {
            Ok(Vec::new())
        } else {
            Ok(vec![col(primary_key).in_list(list, false)])
        }
    }

    /// Read source before rows for one bounded key chunk and aggregate them
    /// with the window's delta rows into grouped contributions.
    async fn stage_before_frame(
        register_context: &SessionContext,
        name: &str,
        frame: DataFrame,
        schema: &SchemaRef,
        rows: u64,
    ) -> Result<(Option<StageGuard>, DataFrame)> {
        if rows == 0 {
            register_context
                .register_batch(name, RecordBatch::new_empty(schema.clone()))?;
            return Ok((None, register_context.table(name).await?));
        }
        let dir = std::env::temp_dir().join(format!(
            "lakesoul-ivm-before-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("data.parquet");
        let uri = format!("file://{}", path.display());
        if let Err(error) = frame
            .write_parquet(
                &uri,
                datafusion::dataframe::DataFrameWriteOptions::new(),
                None,
            )
            .await
        {
            let _ = std::fs::remove_dir_all(&dir);
            return Err(error.into());
        }
        register_context
            .register_parquet(
                name,
                &uri,
                datafusion::prelude::ParquetReadOptions {
                    schema: Some(schema.as_ref()),
                    ..Default::default()
                },
            )
            .await?;
        Ok((
            Some(StageGuard { dir }),
            register_context.table(name).await?,
        ))
    }

    async fn source_chunk_contributions(
        &self,
        context: &SessionContext,
        source: &IvmTable,
        before_groups: &[PartitionFiles],
        contrib_sql: &str,
        primary_key: &str,
        keys: &[ScalarValue],
        delta_batches: &[RecordBatch],
        stage_dir: &std::path::Path,
        prefix: &str,
    ) -> Result<Option<SchemaRef>> {
        let filters = Self::source_key_filters(primary_key, keys)?;
        if filters.is_empty() {
            return Ok(None);
        }
        let chunk_started = std::time::Instant::now();
        let before_started = std::time::Instant::now();
        let source_bucket_num = if source.bucket_columns.len() == 1
            && source.bucket_columns[0] == primary_key
        {
            source
                .hash_bucket_num
                .parse::<u32>()
                .ok()
                .filter(|count| *count > 1)
        } else {
            None
        };
        let provider = self.table_provider_groups(source, before_groups.to_vec());
        let provider = if let Some(bucket_num) = source_bucket_num {
            provider.with_bucket_filters(Self::bucket_filters_for_values(
                primary_key,
                keys,
                bucket_num,
            )?)
        } else {
            provider
        };
        let lookup_context = refresh_session_local();
        lookup_context.register_table("source_before", Arc::new(provider))?;
        let mut before_frame = lookup_context.table("source_before").await?;
        for filter in filters {
            before_frame = before_frame.filter(filter)?;
        }
        let before_elapsed = before_started.elapsed();
        let before_rows = count_frame_rows(before_frame.clone()).await?;
        let (before_stage, _old) = Self::stage_before_frame(
            context,
            "old",
            before_frame,
            &source.schema,
            before_rows as u64,
        )
        .await?;
        let new_frame = context.read_batches(delta_batches.to_vec())?;
        let new_frame = filter_deletes(new_frame, change_column(source))?;
        let _ = context.deregister_table("new")?;
        context.register_table("new", new_frame.into_view())?;
        let _ = before_stage;
        use futures::StreamExt;
        let mut stream = context.sql(contrib_sql).await?.execute_stream().await?;
        let mut output = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            if batch.num_rows() > 0 {
                output.push(batch);
            }
        }
        let output_rows = output.iter().map(|batch| batch.num_rows()).sum::<usize>();
        if output.is_empty() {
            return Ok(None);
        }
        let schema = output[0].schema();
        let frame = context.read_batches(output)?;
        let path = stage_dir.join(format!("{prefix}.parquet"));
        let uri = format!("file://{}", path.display());
        frame
            .write_parquet(
                &uri,
                datafusion::dataframe::DataFrameWriteOptions::new(),
                None,
            )
            .await?;
        tracing::info!(
            keys = keys.len(),
            before_rows,
            before_elapsed = ?before_elapsed,
            output_rows,
            elapsed = ?chunk_started.elapsed(),
            "keyed source chunk finished"
        );
        Ok(Some(schema))
    }

    /// Read the source rows that changed in one window through primary-key
    /// lookups and produce the grouped contributions for that window.
    ///
    /// The delta is consumed as a stream.  For each delta batch only its source
    /// rows are read from the before/current versions; the resulting grouped
    /// contributions are bounded by the delta, not by the source table.
    async fn keyed_source_contributions(
        &self,
        caller_context: &SessionContext,
        source: &IvmTable,
        view: &MultiAggView,
        window: &SourceWindow,
        delta: &DataFrame,
        measures: &[(String, String, DataType)],
        indicators: &[MvStateIndicator],
        sum_counts: &[MvStateSumCount],
    ) -> Result<KeyedContributions> {
        if view.source.primary_keys.len() != 1 {
            return Err(report!(
                "keyed source contribution lookup needs exactly one source primary key"
            ));
        }
        let primary_key = view.source.primary_keys[0].as_str();
        let before_groups = source
            .before_window_groups(&self.client, &window.before_versions)
            .await?;
        let stage_dir = std::env::temp_dir().join(format!(
            "lakesoul-ivm-contrib-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&stage_dir)?;
        let stage_guard = StageGuard {
            dir: stage_dir.clone(),
        };
        let context = refresh_session_local();
        let encoder = Arc::new(GroupKeyRowEncoder::new(
            &view.source.schema,
            &view.group_keys,
        )?);
        let mut input_types = Vec::with_capacity(view.group_keys.len());
        for key in &view.group_keys {
            input_types
                .push(view.source.schema.field_with_name(key)?.data_type().clone());
        }
        let udf_encoder = encoder.clone();
        context.register_udf(datafusion::logical_expr::create_udf(
            "ivm_group_row",
            input_types,
            DataType::Binary,
            datafusion::logical_expr::Volatility::Immutable,
            Arc::new(move |args: &[datafusion::logical_expr::ColumnarValue]| {
                let arrays =
                    datafusion::logical_expr::ColumnarValue::values_to_arrays(args)?;
                let rows = udf_encoder
                    .encode_columns(&arrays)
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?;
                Ok(datafusion::logical_expr::ColumnarValue::Array(Arc::new(
                    rows,
                )))
            }),
        ));
        let keys = quoted_list(&view.group_keys);
        let weight = quote_ident(&unique_weight_alias(&view.source.schema));
        let mut contributions = measures
            .iter()
            .map(|(inner, column, data_type)| {
                Ok(format!(
                    "cast(coalesce(sum({inner} * {weight}), 0) as {}) as __ivm_d_{column}",
                    Self::data_type_sql(data_type)?
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        contributions.extend(indicators.iter().map(|indicator| {
            format!(
                "cast(coalesce(sum(({}) * {weight}), 0) as bigint) as __ivm_d_{}",
                indicator.condition, indicator.count_column
            )
        }));
        for sum_count in sum_counts {
            let inner = sum_measure_inner(measures, &sum_count.output)
                .ok_or_else(|| report!("missing SUM measure for {}", sum_count.output))?;
            contributions.push(sum_count_contribution(
                inner,
                &weight,
                &sum_count.count_column,
            ));
        }
        let contributions = contributions.join(", ");
        let contrib_sql = format!(
            "select {keys}, ivm_group_row({keys}) as \"{IVM_GROUP_ROW_COLUMN}\", \
                    {contributions}, cast(coalesce(sum({weight}), 0) as bigint) as __ivm_delta_rows \
             from (select *, -1 as {weight} from old union all select *, 1 as {weight} from new) t{filter} \
             group by {keys}",
            filter = filter_where(view.filter.as_deref())
        );
        use futures::StreamExt;
        const KEY_CHUNK_ROWS: usize = 131_072;
        let key_index = delta
            .schema()
            .index_of_column(&datafusion::common::Column::from_name(primary_key))
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let mut delta_stream = delta.clone().execute_stream().await?;
        let mut pending: Vec<ScalarValue> = Vec::with_capacity(KEY_CHUNK_ROWS);
        let mut pending_delta: Vec<RecordBatch> = Vec::new();
        let mut output_schema: Option<SchemaRef> = None;
        let mut chunk_index = 0usize;
        while let Some(batch) = delta_stream.next().await {
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            let array = batch.column(key_index);
            let batch_keys = (0..array.len())
                .map(|row| ScalarValue::try_from_array(array, row))
                .collect::<DataFusionResult<Vec<_>>>()?;
            if !pending.is_empty() && pending.len() + batch_keys.len() > KEY_CHUNK_ROWS {
                if let Some(schema) = self
                    .source_chunk_contributions(
                        &context,
                        source,
                        &before_groups,
                        &contrib_sql,
                        primary_key,
                        &pending,
                        &pending_delta,
                        &stage_dir,
                        &format!("chunk_{chunk_index}"),
                    )
                    .await?
                {
                    output_schema = Some(schema);
                    chunk_index += 1;
                }
                pending.clear();
                pending_delta.clear();
            }
            pending.extend(batch_keys);
            pending_delta.push(batch);
        }
        if !pending.is_empty()
            && let Some(schema) = self
                .source_chunk_contributions(
                    &context,
                    source,
                    &before_groups,
                    &contrib_sql,
                    primary_key,
                    &pending,
                    &pending_delta,
                    &stage_dir,
                    &format!("chunk_{chunk_index}"),
                )
                .await?
        {
            output_schema = Some(schema);
            chunk_index += 1;
        }
        let schema = match output_schema {
            Some(schema) => schema,
            None => {
                let mut fields = Vec::new();
                for key in &view.group_keys {
                    let field = view.source.schema.field_with_name(key)?;
                    fields.push(Arc::new(Field::new(
                        key,
                        field.data_type().clone(),
                        true,
                    )));
                }
                fields.push(Arc::new(Field::new(
                    IVM_GROUP_ROW_COLUMN,
                    DataType::Binary,
                    false,
                )));
                for (_, column, data_type) in measures {
                    fields.push(Arc::new(Field::new(
                        format!("__ivm_d_{column}"),
                        data_type.clone(),
                        true,
                    )));
                }
                for indicator in indicators {
                    fields.push(Arc::new(Field::new(
                        format!("__ivm_d_{}", indicator.count_column),
                        DataType::Int64,
                        true,
                    )));
                }
                for sum_count in sum_counts {
                    fields.push(Arc::new(Field::new(
                        format!("__ivm_d_{}", sum_count.count_column),
                        DataType::Int64,
                        true,
                    )));
                }
                fields.push(Arc::new(Field::new(
                    "__ivm_delta_rows",
                    DataType::Int64,
                    true,
                )));
                Arc::new(Schema::new(fields))
            }
        };
        let frame = if chunk_index == 0 {
            caller_context.read_batches(vec![RecordBatch::new_empty(schema)])?
        } else {
            let mut frame: Option<DataFrame> = None;
            for index in 0..chunk_index {
                let path = stage_dir.join(format!("chunk_{index}.parquet"));
                let uri = format!("file://{}", path.display());
                let name = format!("contrib_chunk_{index}");
                caller_context
                    .register_parquet(
                        &name,
                        &uri,
                        datafusion::prelude::ParquetReadOptions {
                            schema: Some(schema.as_ref()),
                            ..Default::default()
                        },
                    )
                    .await?;
                let next = caller_context.table(&name).await?;
                frame = Some(match frame {
                    Some(existing) => existing.union(next)?,
                    None => next,
                });
            }
            let frame = frame.ok_or_else(|| report!("keyed contribution is missing"))?;
            if chunk_index > 1 {
                let row = quote_ident(IVM_GROUP_ROW_COLUMN);
                let mut sums = measures
                    .iter()
                    .map(|(_, column, _)| {
                        let alias = quote_ident(&format!("__ivm_d_{column}"));
                        format!("sum({alias}) as {alias}")
                    })
                    .collect::<Vec<_>>();
                sums.extend(indicators.iter().map(|indicator| {
                    let alias =
                        quote_ident(&format!("__ivm_d_{}", indicator.count_column));
                    format!("sum({alias}) as {alias}")
                }));
                sums.extend(sum_counts.iter().map(|sum_count| {
                    let alias =
                        quote_ident(&format!("__ivm_d_{}", sum_count.count_column));
                    format!("sum({alias}) as {alias}")
                }));
                let sums = sums.join(", ");
                caller_context.register_table("contrib_chunks", frame.into_view())?;
                caller_context
                    .sql(&format!(
                        "select {keys}, {row}, {sums}, sum(__ivm_delta_rows) as __ivm_delta_rows \
                         from contrib_chunks group by {keys}, {row}"
                    ))
                    .await?
            } else {
                frame
            }
        };
        Ok(KeyedContributions {
            frame,
            _guard: stage_guard,
        })
    }

    fn data_type_sql(data_type: &DataType) -> Result<String> {
        Ok(match data_type {
            DataType::Decimal128(precision, scale) => {
                format!("DECIMAL({precision},{scale})")
            }
            DataType::Int64 => "BIGINT".to_string(),
            DataType::Float64 => "DOUBLE".to_string(),
            other => return Err(report!("unsupported state accumulator type {other}")),
        })
    }

    /// Refresh a multi-aggregate view through a group-key state table.
    ///
    /// The state is keyed by the Arrow row encoding of the group keys, so a
    /// wide key is a single binary primary key: the source/MV are never read
    /// in full, and only the groups touched by the window are written.
    pub async fn refresh_multi_agg_state(
        &self,
        view: &MultiAggView,
        state: &IvmTable,
    ) -> Result<Option<i64>> {
        if !view.group_exprs.is_empty() || view.having.is_some() {
            return Err(report!(
                "multi-agg state refresh needs plain group keys without lookup/having"
            ));
        }
        let mv_state = state.table_id == view.mv.table_id;
        // A global view has no group keys; its single accumulator row is
        // keyed by the synthesized constant column instead.
        let synthetic_global = mv_state && view.group_keys.is_empty();
        let effective_group_keys: Vec<String> = if synthetic_global {
            vec![IVM_GLOBAL_GROUP_COLUMN.to_string()]
        } else {
            view.group_keys.clone()
        };
        let (measures, scalars, indicators, averages, count_columns, sum_counts) =
            if mv_state {
                let Some(plan) = multi_agg_mv_state_plan(
                    &view.group_keys,
                    &view.aggregates,
                    &view.source.schema,
                )?
                else {
                    return Err(report!("multi-agg MV state is not eligible"));
                };
                (
                    plan.measures,
                    plan.scalars,
                    plan.indicators,
                    plan.averages,
                    plan.count_columns,
                    plan.sum_counts,
                )
            } else {
                let mut measures = Vec::new();
                for (call, column, _) in &view.aggregates {
                    let call = call.trim();
                    let inner = if call
                        .get(..4)
                        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SUM("))
                        && call.ends_with(')')
                    {
                        call[4..call.len() - 1].trim()
                    } else {
                        return Err(report!(
                            "multi-agg state refresh only supports SUM aggregates"
                        ));
                    };
                    let data_type =
                        view.mv.schema.field_with_name(column)?.data_type().clone();
                    measures.push((inner.to_string(), column.clone(), data_type));
                }
                (
                    measures,
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                )
            };
        self.register_multi_agg_view(view).await?;
        if !mv_state {
            self.register_state_tables(&view.view_id, &[(StateRole::State, state)])
                .await?;
        }
        let window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.source,
                view.filter.as_deref(),
            )
            .await?;
        // The bootstrap is the whole current source; read it through the
        // provider instead of materialising every initial file here.  A new
        // view has no cursors, and `before_versions` still contains the
        // touched partition with a `None` value, so check the values rather
        // than the map's emptiness.
        let bootstrap = window
            .before_versions
            .values()
            .all(|version| version.is_none());
        // A global view over an empty source still has its one summary row,
        // so an empty bootstrap window must run instead of returning early.
        if window.added_files.is_empty() && !(bootstrap && synthetic_global) {
            return Ok(None);
        }
        let identity = window.identity.clone();
        let record = match self
            .begin_window(&view.view_id, &identity, &view.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, window.cursors).await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let context = refresh_session();
        let delta = if bootstrap {
            None
        } else {
            Some(self.groups_table_frame(
                &context,
                &view.source,
                window.added_files.clone(),
            )?)
        };
        let keyed = !view.source.primary_keys.is_empty();
        let source_partitions = self
            .changed_partition_restriction(&window, &view.source.range_partition_columns);
        let versions: Vec<PartitionVersion> = window
            .before_versions
            .iter()
            .filter_map(|(partition_desc, version)| {
                version.map(|version| PartitionVersion {
                    partition_desc: partition_desc.clone(),
                    version,
                })
            })
            .collect();
        let empty_old = dataframe(&context, Vec::new(), &view.source.schema)?;
        let keyed_contributions = if keyed
            && !versions.is_empty()
            && view.source.primary_keys.len() == 1
            && scalars.is_empty()
            && averages.is_empty()
            && !synthetic_global
        {
            let delta = delta
                .as_ref()
                .ok_or_else(|| report!("multi-agg refresh without a delta"))?;
            Some(
                self.keyed_source_contributions(
                    &context,
                    &view.source,
                    view,
                    &window,
                    delta,
                    &measures,
                    &indicators,
                    &sum_counts,
                )
                .await?,
            )
        } else {
            None
        };
        let (old, new, bootstrap_new) = if keyed_contributions.is_some() {
            (empty_old.clone(), empty_old, None)
        } else if keyed && !versions.is_empty() && view.source.primary_keys.len() > 1 {
            // A composite primary key cannot use the single-column chunked
            // contribution path.  Read the before/current rows for exactly
            // the changed tuples through the arrow-Row key lookup instead of
            // scanning the full source.
            let delta = delta
                .as_ref()
                .ok_or_else(|| report!("multi-agg refresh without a delta"))?;
            let key_exprs = view
                .source
                .primary_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();
            let delta_keys = delta.clone().select(key_exprs.clone())?.distinct()?;
            // A deleted key has no current row: looking it up would read the
            // tombstone and add the deleted values back to the contribution.
            let new_keys = filter_deletes(delta.clone(), change_column(&view.source))?
                .select(key_exprs)?
                .distinct()?;
            let old = filter_deletes(
                self.lookup_source_before_by_pks(
                    &context,
                    &view.source,
                    &window,
                    delta_keys,
                )
                .await?,
                change_column(&view.source),
            )?;
            let new = filter_deletes(
                self.lookup_source_by_join_keys_null_safe(
                    &context,
                    &view.source,
                    new_keys,
                    &view.source.primary_keys,
                    &view.source.primary_keys,
                    true,
                )
                .await?,
                change_column(&view.source),
            )?;
            (old, new, None)
        } else if keyed && !versions.is_empty() {
            let delta = delta
                .as_ref()
                .ok_or_else(|| report!("multi-agg refresh without a delta"))?;
            let key_names = view
                .source
                .primary_keys
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            let key_exprs = view
                .source
                .primary_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();
            let delta_keys = delta.clone().select(key_exprs)?.distinct()?;
            let before =
                self.at_versions_table_frame(&context, &view.source, versions)?;
            let old = before.join(
                delta_keys.clone(),
                JoinType::LeftSemi,
                &key_names,
                &key_names,
                None,
            )?;
            let current = if let Some(restriction) = source_partitions.as_deref() {
                self.current_table_frame_filtered_partitions(
                    &context,
                    &view.source,
                    Vec::new(),
                    restriction,
                )
                .await?
            } else {
                self.current_table_frame(&context, &view.source)?
            };
            let new = current.join(
                delta_keys,
                JoinType::LeftSemi,
                &key_names,
                &key_names,
                None,
            )?;
            (old, new, None)
        } else if bootstrap {
            (
                empty_old.clone(),
                empty_old,
                Some(self.table_provider(&view.source)),
            )
        } else {
            let new = filter_deletes(
                delta.ok_or_else(|| report!("multi-agg refresh without a delta"))?,
                change_column(&view.source),
            )?;
            (empty_old, new, None)
        };
        context.register_table("old", old.into_view())?;
        if let Some(provider) = bootstrap_new {
            context.register_table("new", Arc::new(provider))?;
        } else {
            context.register_table("new", new.into_view())?;
        }
        let keys = quoted_list(&view.group_keys);
        let weight = quote_ident(&unique_weight_alias(&view.source.schema));
        let mut contributions = measures
            .iter()
            .map(|(inner, column, data_type)| {
                Ok(format!(
                    "cast(coalesce(sum({inner} * {weight}), 0) as {}) as __ivm_d_{column}",
                    Self::data_type_sql(data_type)?
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        // A global view's scalars are constants (no group key to reference):
        // emit them as literals so they survive an empty source, where
        // `max(...)` over zero rows would be NULL.
        contributions.extend(
            scalars
                .iter()
                .map(|(call, column, data_type)| {
                    if synthetic_global {
                        Ok(format!(
                            "cast({call} as {}) as __ivm_d_{column}",
                            Self::data_type_sql(data_type)?
                        ))
                    } else {
                        Ok(format!("max({call}) as __ivm_d_{column}"))
                    }
                })
                .collect::<Result<Vec<_>>>()?,
        );
        contributions.extend(indicators.iter().map(|indicator| {
            format!(
                "cast(coalesce(sum(({}) * {weight}), 0) as bigint) as __ivm_d_{}",
                indicator.condition, indicator.count_column
            )
        }));
        for sum_count in &sum_counts {
            let inner = sum_measure_inner(&measures, &sum_count.output)
                .ok_or_else(|| report!("missing SUM measure for {}", sum_count.output))?;
            contributions.push(sum_count_contribution(
                inner,
                &weight,
                &sum_count.count_column,
            ));
        }
        for average in &averages {
            let sum_type_sql = Self::data_type_sql(&average.sum_type)?;
            contributions.push(format!(
                "cast(coalesce(sum(cast(case when {} is not null then {} * {weight} end as {sum_type_sql})), cast(0 as {sum_type_sql})) as {sum_type_sql}) as __ivm_d_{}",
                average.inner,
                average.inner,
                average.sum_column
            ));
            // Written as a single CASE (not `(case ... then 1 end) * w`) so
            // it stays structurally distinct from a COUNT measure over the
            // same argument, whose expressions DataFusion would otherwise
            // deduplicate into one aggregate.
            contributions.push(format!(
                "cast(coalesce(sum(case when {} is not null then cast({weight} as bigint) else cast(0 as bigint) end), 0) as bigint) as __ivm_d_{}",
                average.inner, average.count_column
            ));
        }
        contributions.push(format!(
            "cast(coalesce(sum({weight}), 0) as bigint) as __ivm_delta_rows"
        ));
        let group_row = if mv_state {
            String::new()
        } else {
            format!(", ivm_group_row({keys}) as \"{IVM_GROUP_ROW_COLUMN}\"")
        };
        let (keys_sql, group_by) = if synthetic_global {
            (
                format!("cast(1 as bigint) as \"{IVM_GLOBAL_GROUP_COLUMN}\""),
                String::new(),
            )
        } else {
            (keys.clone(), format!(" group by {keys}"))
        };
        let contrib_sql = format!(
            "select {keys_sql}{group_row}, {contributions} \
             from (select *, -1 as {weight} from old union all select *, 1 as {weight} from new) t{filter}{group_by}",
            contributions = contributions.join(", "),
            filter = filter_where(view.filter.as_deref())
        );
        if !mv_state {
            let mut input_types = Vec::with_capacity(view.group_keys.len());
            for key in &view.group_keys {
                input_types
                    .push(view.source.schema.field_with_name(key)?.data_type().clone());
            }
            context.register_udf(crate::runtime::group_row_udf_for_types(input_types)?);
        }
        if bootstrap {
            use futures::StreamExt;
            let frame = context.sql(&contrib_sql).await?;
            if mv_state {
                let mut stream = frame.execute_stream().await?;
                let mv_schema = view.mv.schema.clone();
                let group_keys = effective_group_keys.clone();
                let mut commit_ids: Vec<String> = Vec::new();
                let mut chunk: Vec<RecordBatch> = Vec::new();
                let mut chunk_rows = 0usize;
                let mut writes = 0usize;
                let mut contrib_rows = 0usize;
                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    contrib_rows += batch.num_rows();
                    let batch = Self::bootstrap_mv_batch(
                        &batch,
                        &mv_schema,
                        &group_keys,
                        &indicators,
                        &averages,
                        &measures
                            .iter()
                            .map(|(_, column, _)| column.clone())
                            .collect::<Vec<_>>(),
                        &sum_counts,
                        epoch,
                    )?;
                    chunk_rows += batch.num_rows();
                    chunk.push(batch);
                    if chunk_rows >= crate::table::MAX_STATE_APPEND_ROWS {
                        let batches = std::mem::take(&mut chunk);
                        commit_ids
                            .extend(view.mv.append_batches(&self.client, batches).await?);
                        chunk_rows = 0;
                        writes += 1;
                    }
                }
                if !chunk.is_empty() {
                    commit_ids.extend(view.mv.append_batches(&self.client, chunk).await?);
                    writes += 1;
                }
                tracing::info!(
                    contrib_rows,
                    writes,
                    "multi-agg MV-state bootstrap finished"
                );
                self.checkpoint_epoch_states(&record).await?;
                let mv_versions =
                    output_partition_versions(&self.client, &view.mv).await?;
                self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
                    .await?;
                self.advance_cursors(&view.view_id, window.cursors).await?;
                return Ok(Some(epoch));
            }
            let mut stream = frame.execute_stream().await?;
            let state_schema = state.schema.clone();
            let mv_schema = view.mv.schema.clone();
            let group_keys = view.group_keys.clone();
            let mut commit_ids: Vec<String> = Vec::new();
            let mut state_chunk: Vec<RecordBatch> = Vec::new();
            let mut mv_chunk: Vec<RecordBatch> = Vec::new();
            let mut chunk_rows = 0usize;
            let mut contrib_rows = 0usize;
            let mut state_writes = 0usize;
            let mut mv_writes = 0usize;
            let mut write_elapsed = std::time::Duration::ZERO;
            let bootstrap_started = std::time::Instant::now();
            let mut first_batch_elapsed = None;
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                if batch.num_rows() == 0 {
                    continue;
                }
                if first_batch_elapsed.is_none() {
                    first_batch_elapsed = Some(bootstrap_started.elapsed());
                }
                contrib_rows += batch.num_rows();
                let state_batch = Self::bootstrap_state_batch(
                    &batch,
                    &state_schema,
                    &group_keys,
                    epoch,
                )?;
                let mv_batch = Self::bootstrap_mv_batch(
                    &batch,
                    &mv_schema,
                    &group_keys,
                    &[],
                    &[],
                    &[],
                    &[],
                    epoch,
                )?;
                chunk_rows += state_batch.num_rows();
                state_chunk.push(state_batch);
                mv_chunk.push(mv_batch);
                if chunk_rows >= crate::table::MAX_STATE_APPEND_ROWS {
                    let write_started = std::time::Instant::now();
                    let state_batches = std::mem::take(&mut state_chunk);
                    let mv_batches = std::mem::take(&mut mv_chunk);
                    let (mv_ids, state_ids) = view
                        .mv
                        .append_batches_pair(
                            &self.client,
                            mv_batches,
                            state,
                            state_batches,
                        )
                        .await?;
                    commit_ids.extend(state_ids);
                    commit_ids.extend(mv_ids);
                    write_elapsed += write_started.elapsed();
                    state_writes += 1;
                    mv_writes += 1;
                    chunk_rows = 0;
                }
            }
            if !state_chunk.is_empty() {
                let write_started = std::time::Instant::now();
                let (mv_ids, state_ids) = view
                    .mv
                    .append_batches_pair(&self.client, mv_chunk, state, state_chunk)
                    .await?;
                commit_ids.extend(state_ids);
                commit_ids.extend(mv_ids);
                write_elapsed += write_started.elapsed();
                state_writes += 1;
                mv_writes += 1;
            }
            tracing::info!(
                contrib_rows,
                state_writes,
                mv_writes,
                first_batch_elapsed = ?first_batch_elapsed,
                write_elapsed = ?write_elapsed,
                total_elapsed = ?bootstrap_started.elapsed(),
                "multi-agg bootstrap finished"
            );
            self.checkpoint_epoch_states(&record).await?;
            let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
            self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
                .await?;
            self.advance_cursors(&view.view_id, window.cursors).await?;
            return Ok(Some(epoch));
        }
        let contrib = if let Some(keyed) = &keyed_contributions {
            keyed.frame.clone()
        } else {
            context.sql(&contrib_sql).await?
        };
        let state_partitions =
            self.changed_partition_restriction(&window, &state.range_partition_columns);
        let state_groups = if let Some(restriction) = state_partitions.as_deref() {
            state
                .current_groups_for_partitions(&self.client, restriction)
                .await?
        } else {
            state.current_groups(&self.client).await?
        };
        let state_bucket_num = if mv_state {
            if state.bucket_columns == effective_group_keys {
                state
                    .hash_bucket_num
                    .parse::<usize>()
                    .ok()
                    .filter(|count| *count > 1)
                    .unwrap_or(1)
            } else {
                1
            }
        } else if state.bucket_columns.len() == 1
            && state.bucket_columns[0] == IVM_GROUP_ROW_COLUMN
        {
            state
                .hash_bucket_num
                .parse::<usize>()
                .ok()
                .filter(|count| *count > 1)
                .unwrap_or(1)
        } else {
            1
        };
        let state_groups_by_bucket =
            super::keyed_plan::groups_by_bucket(state_groups, state_bucket_num);
        let measure_columns = measures
            .iter()
            .map(|(_, column, _)| column.clone())
            .collect::<Vec<_>>();
        let scalar_columns = scalars
            .iter()
            .map(|(_, column, _)| column.clone())
            .collect::<Vec<_>>();
        let key = if mv_state {
            super::keyed_plan::PkLookupKey::Columns {
                input_columns: effective_group_keys.clone(),
                table_columns: effective_group_keys.clone(),
                null_safe: true,
            }
        } else {
            super::keyed_plan::PkLookupKey::BinaryRow {
                column: IVM_GROUP_ROW_COLUMN.to_string(),
            }
        };
        // The merge is a logical extension node: the bucket shuffle, the keyed
        // lookup and the state merge are all planned as worker stages.
        let layout = super::keyed_plan::StateMergeLayout::new(
            measure_columns,
            scalar_columns,
            indicators.clone(),
            averages.clone(),
            count_columns.clone(),
            sum_counts.clone(),
        );
        let merge = super::keyed_plan::state_merge_dataframe(
            &context,
            contrib,
            state.clone(),
            state_groups_by_bucket,
            state_bucket_num,
            effective_group_keys.clone(),
            layout,
            key,
            epoch,
        )?;
        let write_started = std::time::Instant::now();
        let mut commit_ids = Vec::new();
        if mv_state {
            let outcome = append_dataframe(&view.mv, &self.client, merge).await?;
            commit_ids.extend(outcome.commit_ids);
            tracing::info!(
                rows = outcome.rows,
                elapsed = ?write_started.elapsed(),
                "multi-agg MV-state incremental finished"
            );
        } else {
            let outcome =
                write_dataframe_dual(state, &view.mv, &self.client, merge).await?;
            commit_ids.extend(outcome.state_ids);
            commit_ids.extend(outcome.mv_ids);
            tracing::info!(
                state_keys = outcome.state_rows,
                mv_rows = outcome.mv_rows,
                elapsed = ?write_started.elapsed(),
                "multi-agg keyed incremental finished"
            );
        }
        self.checkpoint_epoch_states(&record).await?;
        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, window.cursors).await?;
        Ok(Some(epoch))
    }

    /// Refresh a multi-aggregate view from its row-level source state.
    ///
    /// The state stores every current source row keyed by the group keys and
    /// the source primary key.  A window updates only the changed rows, then
    /// reads the state rows of the affected groups by a group-key prefix and
    /// recomputes those groups.  Arbitrary aggregates (COUNT, MAX, scalar
    /// group expressions) therefore never scan the full source.
    /// Populate the partial state from the full row state.  Used once when
    /// the partial state is first created for an existing populated row
    /// state (or after a rebuild truncated it).
    async fn sync_multi_agg_partials(
        &self,
        context: &SessionContext,
        state: &IvmTable,
        partial: &IvmTable,
        plan: &MultiAggPartialPlan,
        keys: &[String],
        filter: Option<&str>,
        epoch: i64,
    ) -> Result<Vec<String>> {
        let frame = self.current_table_frame(context, state)?;
        context.register_table("partial_state", frame.into_view())?;
        let keys_sql = quoted_list(keys);
        let partial_sql = plan.partial_select().join(", ");
        let sql = format!(
            "select {keys_sql}, {partial_sql} from partial_state{} \
             group by {keys_sql}",
            filter_where(filter)
        );
        let rows = context.sql(&sql).await?;
        let mut columns = keys.to_vec();
        columns.extend(
            plan.partial_columns()
                .into_iter()
                .map(|(column, _)| column.to_string()),
        );
        let rows = cast_frame_columns(rows, &partial.schema, &columns)?;
        let mut select = keys.iter().map(|key| col(key.as_str())).collect::<Vec<_>>();
        select.extend(
            columns
                .iter()
                .skip(keys.len())
                .map(|column| col(column.as_str())),
        );
        let mut sort_exprs = keys.iter().map(|key| column_expr(key)).collect::<Vec<_>>();
        sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
        let ops = rows
            .select(select)?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?
            .sort_by(sort_exprs)?;
        let outcome = append_dataframe(partial, &self.client, ops).await?;
        Ok(outcome.commit_ids)
    }

    /// Recompute the partial aggregates of the changed `(group, partition)`
    /// pairs from the row state of exactly those pairs.
    async fn multi_agg_partial_rows(
        &self,
        context: &SessionContext,
        changed_state: DataFrame,
        partial: &IvmTable,
        plan: &MultiAggPartialPlan,
        keys: &[String],
        filter: Option<&str>,
    ) -> Result<DataFrame> {
        context.register_table("partial_src", changed_state.into_view())?;
        let keys_sql = quoted_list(keys);
        let partial_sql = plan.partial_select().join(", ");
        let sql = format!(
            "select {keys_sql}, {partial_sql} from partial_src{} \
             group by {keys_sql}",
            filter_where(filter)
        );
        let rows = context.sql(&sql).await?;
        let mut columns = keys.to_vec();
        columns.extend(
            plan.partial_columns()
                .into_iter()
                .map(|(column, _)| column.to_string()),
        );
        cast_frame_columns(rows, &partial.schema, &columns)
    }

    /// Replace the partial aggregate rows of `pairs` with `rows`; a pair with
    /// no remaining row state is deleted.
    async fn update_multi_agg_partials(
        &self,
        context: &SessionContext,
        pairs: DataFrame,
        rows: DataFrame,
        partial: &IvmTable,
        plan: &MultiAggPartialPlan,
        keys: &[String],
        epoch: i64,
    ) -> Result<Vec<String>> {
        let partial_columns = plan.partial_columns();
        let key_exprs = keys.iter().map(|key| col(key.as_str())).collect::<Vec<_>>();
        let mut key_only = Vec::with_capacity(keys.len());
        for key in keys {
            key_only.push(col(key.as_str()));
        }
        let existing = rows.clone().select(key_exprs.clone())?.distinct()?;
        let mut deletes = pairs
            .join(
                existing,
                datafusion::prelude::JoinType::LeftAnti,
                &keys.iter().map(String::as_str).collect::<Vec<_>>(),
                &keys.iter().map(String::as_str).collect::<Vec<_>>(),
                None,
            )?
            .select(key_only.clone())?;
        for (column, data_type) in &partial_columns {
            deletes = deletes.with_column(
                column,
                Expr::Literal(ScalarValue::try_from(data_type)?, None),
            )?;
        }
        let mut select = key_only;
        select.extend(partial_columns.iter().map(|(column, _)| col(*column)));
        let deletes = deletes
            .select(select.clone())?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let inserts = rows
            .select(select)?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let mut sort_exprs = keys.iter().map(|key| column_expr(key)).collect::<Vec<_>>();
        sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
        let ops =
            collapse_update_deletes(&self.metadata, context, partial, inserts, deletes)
                .await?
                .sort_by(sort_exprs)?;
        let _ = context;
        let outcome = append_dataframe(partial, &self.client, ops).await?;
        Ok(outcome.commit_ids)
    }

    async fn refresh_multi_agg_rows(
        &self,
        view: &MultiAggView,
        state: &IvmTable,
    ) -> Result<Option<i64>> {
        self.register_multi_agg_view(view).await?;
        self.register_state_tables(&view.view_id, &[(StateRole::MultiAggRows, state)])
            .await?;
        let window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.source,
                view.filter.as_deref(),
            )
            .await?;
        if window.added_files.is_empty() {
            return Ok(None);
        }
        let identity = window.identity.clone();
        let record = match self
            .begin_window(&view.view_id, &identity, &view.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, window.cursors).await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let context = refresh_session();
        let partial_plan = if view.having.is_none()
            && view.having_lookup.is_none()
            && !view.group_keys.is_empty()
            && !state.range_partition_columns.is_empty()
        {
            multi_agg_partial_plan(
                &view.group_keys,
                &view.aggregates,
                &view.source.schema,
            )?
        } else {
            None
        };
        let partial_state = match (
            partial_plan.as_ref(),
            self.metadata
                .get_state(&view.view_id, StateRole::MultiAggPartials)
                .await?,
        ) {
            (Some(plan), Some(existing)) => {
                let partial = self.open_table_by_id(&existing.table_id).await?;
                multi_agg_partial_state_matches(&partial, state, plan, &view.group_keys)
                    .then_some(partial)
            }
            _ => None,
        };
        if let Some(partial) = &partial_state {
            self.register_state_tables(
                &view.view_id,
                &[(StateRole::MultiAggPartials, partial)],
            )
            .await?;
        }
        let mut commit_ids: Vec<String> = Vec::new();
        let delta =
            self.groups_table_frame(&context, &view.source, window.added_files.clone())?;
        // The state is already projected to the columns the view reads.
        // Computed group keys are part of its schema as well.  The epoch is
        // bookkeeping; the source change marker stays because the recompute
        // SQL reads it.
        let state_fields = state
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .filter(|column| {
                column != IVM_EPOCH_COLUMN
                    && (view.source.schema.field_with_name(column).is_ok()
                        || view.group_keys.contains(column))
            })
            .collect::<Vec<_>>();
        let pk_exprs = view
            .source
            .primary_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let bootstrap = window
            .before_versions
            .values()
            .all(|version| version.is_none());
        let before = if bootstrap {
            dataframe(&context, Vec::new(), &view.source.schema)?
        } else {
            let contribution = delta.clone().select(pk_exprs)?.distinct()?;
            let before = self
                .lookup_source_before_by_pks(
                    &context,
                    &view.source,
                    &window,
                    contribution,
                )
                .await?;
            filter_deletes(before, change_column(&view.source))?
        };
        // `before` feeds the old-side state ops, the affected groups and the
        // SQL old CTE.  Keep one materialized copy so the keyed before-image
        // lookup runs once per window.
        let before_batches = before.clone().collect().await?;
        let before = if before_batches.is_empty() {
            before
        } else {
            context.read_batches(before_batches)?
        };
        let delta_clean = filter_deletes(delta.clone(), change_column(&view.source))?;
        let before_keys = project_group_keys_frame(
            &context,
            before.clone(),
            &view.source.schema,
            &view.group_keys,
            &view.group_exprs,
        )?;
        let delta_keys = project_group_keys_frame(
            &context,
            delta.clone(),
            &view.source.schema,
            &view.group_keys,
            &view.group_exprs,
        )?;
        let delta_clean_keys = project_group_keys_frame(
            &context,
            delta_clean,
            &view.source.schema,
            &view.group_keys,
            &view.group_exprs,
        )?;
        let before_data = project_frame(before_keys.clone(), &state_fields)?;
        let delta_data = project_frame(delta_clean_keys.clone(), &state_fields)?;
        let before_ops = before_data
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let new_ops = delta_data
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let mut state_ops = before_ops.union(new_ops)?;
        let mut sort_exprs = state
            .primary_keys
            .iter()
            .map(|key| column_expr(key))
            .collect::<Vec<_>>();
        sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
        state_ops = state_ops.sort_by(sort_exprs)?;
        let state_outcome = append_dataframe(state, &self.client, state_ops).await?;
        commit_ids.extend(state_outcome.commit_ids);

        context.register_table("old", before_keys.clone().into_view())?;
        context.register_table("delta", delta_keys.clone().into_view())?;
        let before_groups =
            project_frame(before_keys.clone(), &view.group_keys)?.distinct()?;
        let delta_groups = project_frame(delta_keys, &view.group_keys)?.distinct()?;
        let affected = before_groups.union(delta_groups)?.distinct()?;
        let partial_source;
        let parts = if let (Some(partial), Some(plan)) = (&partial_state, &partial_plan) {
            // The row state is partitioned by the source partition; a
            // partial aggregate is kept per (group, partition), so only the
            // partitions the window changed are read and recomputed.
            let mut keys = view.group_keys.clone();
            for column in &state.range_partition_columns {
                if !keys.contains(column) {
                    keys.push(column.clone());
                }
            }
            let project_pairs = |frame: DataFrame| -> Result<DataFrame> {
                let frame = frame.select(
                    keys.iter().map(|key| col(key.as_str())).collect::<Vec<_>>(),
                )?;
                cast_frame_columns(frame, &state.schema, &keys)
            };
            let before_pairs = project_pairs(before_keys.clone())?;
            let delta_pairs = project_pairs(delta_clean_keys.clone())?;
            let pairs = before_pairs.union(delta_pairs)?.distinct()?;
            if !bootstrap
                && partial.current_files(&self.client).await?.is_empty()
                && !state.current_files(&self.client).await?.is_empty()
            {
                // The partial state was just created for an existing
                // populated row state: build it once from the full state.
                crate::observability::note_full_scan(&state.table_name);
                commit_ids.extend(
                    self.sync_multi_agg_partials(
                        &context,
                        state,
                        partial,
                        plan,
                        &keys,
                        view.filter.as_deref(),
                        epoch,
                    )
                    .await?,
                );
            }
            let changed_state = self
                .lookup_source_by_join_keys_null_safe(
                    &context,
                    state,
                    pairs.clone(),
                    &keys,
                    &keys,
                    true,
                )
                .await?;
            let partial_rows = self
                .multi_agg_partial_rows(
                    &context,
                    changed_state,
                    partial,
                    plan,
                    &keys,
                    view.filter.as_deref(),
                )
                .await?;
            commit_ids.extend(
                self.update_multi_agg_partials(
                    &context,
                    pairs,
                    partial_rows,
                    partial,
                    plan,
                    &keys,
                    epoch,
                )
                .await?,
            );
            let merge_rows = self
                .lookup_source_by_join_keys_null_safe(
                    &context,
                    partial,
                    affected.clone(),
                    &view.group_keys,
                    &view.group_keys,
                    true,
                )
                .await?;
            context.register_table("src", merge_rows.into_view())?;
            let mut source = partial.clone();
            // The registered rows are already merged logical partials; hide
            // the bookkeeping columns from the merge SQL so it does not add a
            // delete filter intended for raw changelog rows.
            source.cdc_column = None;
            let fields = source
                .schema
                .fields()
                .iter()
                .filter(|field| {
                    field.name() != IVM_ROW_KINDS_COLUMN
                        && field.name() != IVM_EPOCH_COLUMN
                })
                .cloned()
                .collect::<Vec<_>>();
            source.schema = Arc::new(Schema::new(fields));
            partial_source = source;
            let first = &plan.columns[0];
            let extra_aggregates = plan.columns[1..]
                .iter()
                .map(|column| RecomputeAggregate {
                    call: plan.merge_call(column),
                    column: column.output.clone(),
                })
                .collect();
            RecomputeParts {
                view_id: &view.view_id,
                source: &partial_source,
                mv: &view.mv,
                group_keys: &view.group_keys,
                group_exprs: &[],
                aggregate_call: plan.merge_call(first),
                column: first.output.clone(),
                extra_aggregates,
                distinct_columns: None,
                lookup: None,
                filter: None,
                having: None,
            }
        } else {
            let state_partitions = if !state.range_partition_columns.is_empty()
                && state
                    .range_partition_columns
                    .iter()
                    .all(|column| view.group_keys.contains(column))
            {
                self.changed_partition_restriction(
                    &window,
                    &state.range_partition_columns,
                )
            } else {
                None
            };
            let state_rows = match &state_partitions {
                Some(restriction) => {
                    self.lookup_source_by_join_keys_in_partitions(
                        &context,
                        state,
                        affected.clone(),
                        &view.group_keys,
                        &view.group_keys,
                        true,
                        restriction,
                        true,
                    )
                    .await?
                }
                None => {
                    self.lookup_source_by_join_keys_null_safe(
                        &context,
                        state,
                        affected.clone(),
                        &view.group_keys,
                        &view.group_keys,
                        true,
                    )
                    .await?
                }
            };
            let src = project_frame(state_rows, &state_fields)?;
            context.register_table("src", src.into_view())?;
            view.parts()?
        };
        // The row-state refresh already knows the affected groups.  Probe the
        // MV by those group keys instead of scanning the whole MV for the
        // delete/insert sides; a bucket layout on the group keys narrows the
        // read further.  A lookup (HAVING subquery) can affect groups with no
        // source delta, so it keeps the full scan.
        let keyed_mv = parts.lookup.is_none();
        if keyed_mv {
            let mv_rows = self
                .lookup_source_by_join_keys_null_safe(
                    &context,
                    &view.mv,
                    affected.clone(),
                    &view.group_keys,
                    &view.group_keys,
                    true,
                )
                .await?;
            context.register_table("mv", mv_rows.into_view())?;
        } else {
            crate::observability::note_full_scan(&view.mv.table_name);
            context.register_table("mv", Arc::new(self.table_provider(&view.mv)))?;
        }
        // A bootstrap writes only inserts into an empty MV: the delete side
        // and its key ordering are unnecessary, and the global ORDER BY would
        // sort the whole result in one plan.  Rebuild SQL streams the same
        // groups in whatever order the aggregate produces them.
        let sql = if bootstrap {
            recompute_rebuild_sql(&parts, epoch)
        } else {
            recompute_refresh_sql(&parts, epoch, false)
        };
        let frame = match context.sql(&sql).await {
            Ok(frame) => frame,
            Err(error) => {
                tracing::error!(
                    %sql,
                    source = %parts.source.table_name,
                    cdc = ?parts.source.cdc_column,
                    partial = ?partial_state.is_some(),
                    "multi-agg SQL failed"
                );
                return Err(error.into());
            }
        };
        let frame = if bootstrap {
            frame
        } else {
            collapse_update_delta(&self.metadata, &context, &view.mv, frame).await?
        };
        let mv_outcome = append_dataframe(&view.mv, &self.client, frame).await?;
        commit_ids.extend(mv_outcome.commit_ids);
        self.checkpoint_epoch_states(&record).await?;
        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, window.cursors).await?;
        Ok(Some(epoch))
    }

    /// Rebuild a multi-aggregate view from the full source state.
    pub async fn rebuild_multi_agg(&self, view: &MultiAggView) -> Result<i64> {
        self.register_multi_agg_view(view).await?;
        validate_multi_agg_view(view)?;
        if view.mv_state {
            self.metadata
                .set_view_status(&view.view_id, "rebuilding")
                .await?;
            let generation = self.metadata.bump_generation(&view.view_id).await?;
            self.metadata.delete_cursors(&view.view_id).await?;
            view.mv.truncate(&self.client).await?;
            let Some(epoch) = self.refresh_multi_agg_state(view, &view.mv).await? else {
                return Err(report!(
                    "multi-agg rebuild for {} found no source files (generation {generation})",
                    view.view_id
                ));
            };
            self.metadata
                .set_view_status(&view.view_id, "active")
                .await?;
            return Ok(epoch);
        }
        if let Some(existing) = self
            .metadata
            .get_state(&view.view_id, StateRole::MultiAggRows)
            .await?
        {
            let state = self.open_table_by_id(&existing.table_id).await?;
            self.metadata
                .set_view_status(&view.view_id, "rebuilding")
                .await?;
            let generation = self.metadata.bump_generation(&view.view_id).await?;
            self.metadata.delete_cursors(&view.view_id).await?;
            view.mv.truncate(&self.client).await?;
            state.truncate(&self.client).await?;
            if let Some(existing) = self
                .metadata
                .get_state(&view.view_id, StateRole::MultiAggPartials)
                .await?
            {
                self.open_table_by_id(&existing.table_id)
                    .await?
                    .truncate(&self.client)
                    .await?;
            }
            let Some(epoch) = self.refresh_multi_agg_rows(view, &state).await? else {
                return Err(report!(
                    "multi-agg rebuild for {} found no source files (generation {generation})",
                    view.view_id
                ));
            };
            self.metadata
                .set_view_status(&view.view_id, "active")
                .await?;
            return Ok(epoch);
        }
        if Self::multi_agg_state_eligible(view)
            && let Some(state) = &view.state
        {
            self.metadata
                .set_view_status(&view.view_id, "rebuilding")
                .await?;
            let generation = self.metadata.bump_generation(&view.view_id).await?;
            self.metadata.delete_cursors(&view.view_id).await?;
            view.mv.truncate(&self.client).await?;
            state.truncate(&self.client).await?;
            let Some(epoch) = self.refresh_multi_agg_state(view, state).await? else {
                return Err(report!(
                    "multi-agg rebuild for {} found no source files (generation {generation})",
                    view.view_id
                ));
            };
            self.metadata
                .set_view_status(&view.view_id, "active")
                .await?;
            return Ok(epoch);
        }
        let parts = view.parts()?;
        validate_recompute_view(&parts)?;
        self.rebuild_recomputed(&parts).await
    }
}

#[cfg(test)]
mod mv_state_plan_tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};

    fn source_schema() -> Schema {
        Schema::new(vec![
            Field::new("region", DataType::Utf8, false),
            Field::new("doc_no", DataType::Utf8, false),
            Field::new("kind", DataType::Utf8, true),
            Field::new("amount", DataType::Decimal128(18, 6), true),
        ])
    }

    fn keys() -> Vec<String> {
        vec!["region".to_string(), "doc_no".to_string()]
    }

    #[test]
    fn recognizes_an_indicator_max() {
        let plan = multi_agg_mv_state_plan(
            &keys(),
            &[
                (
                    "sum(amount)".to_string(),
                    "total".to_string(),
                    DataType::Decimal128(28, 6),
                ),
                (
                    "max(CASE WHEN (kind = 'a') THEN 1 ELSE 0 END)".to_string(),
                    "has_a".to_string(),
                    DataType::Int64,
                ),
            ],
            &source_schema(),
        )
        .unwrap()
        .expect("the SUM plus indicator MAX layout is eligible");
        assert_eq!(plan.measures.len(), 1);
        assert_eq!(plan.indicators.len(), 1);
        let indicator = &plan.indicators[0];
        assert_eq!(indicator.output, "has_a");
        assert_eq!(indicator.kind, MinMaxKind::Max);
        assert_eq!(indicator.count_column, "__ivm_cnt_has_a");
        assert_eq!(
            plan.hidden_columns(),
            vec![
                ("__ivm_cnt_has_a".to_string(), DataType::Int64),
                ("__ivm_sumcnt_total".to_string(), DataType::Int64),
            ]
        );
    }

    #[test]
    fn rejects_an_arbitrary_max() {
        let plan = multi_agg_mv_state_plan(
            &keys(),
            &[
                (
                    "sum(amount)".to_string(),
                    "total".to_string(),
                    DataType::Decimal128(28, 6),
                ),
                (
                    "max(amount)".to_string(),
                    "peak".to_string(),
                    DataType::Decimal128(18, 6),
                ),
            ],
            &source_schema(),
        )
        .unwrap();
        assert!(plan.is_none());
    }
}
