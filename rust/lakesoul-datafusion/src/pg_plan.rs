// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Logical-plan rewrites for PostgreSQL `INSERT` sources.
//!
//! A PostgreSQL array column is an Arrow `List` whose element field carries
//! the semantic type (`pg.type`, `pg.typmod`, JSON extension). DataFusion's
//! `VALUES` executor evaluates every row into a `ScalarValue` and builds the
//! output with `ScalarValue::iter_to_array`, which reconstructs a list from the
//! element *data type* only. A `Values` node whose schema carries element
//! metadata therefore cannot produce a matching batch: the evaluated list has
//! lost the metadata.
//!
//! [`cast_values_to_declared_types`] therefore gives the `Values` node physical
//! (metadata-free) column types and puts a projection above it that casts the
//! columns back to the declared types. A projection evaluates arrays directly,
//! so the cast's target field — metadata included — reaches the batch. The
//! projection keeps the original column names, so the insert planner's
//! projection above it still resolves.
//!
//! `INSERT ... VALUES` also inherits its top-level nullability from the
//! destination. Allow NULLs in the source batch so the sink can enforce the
//! destination's NOT NULL constraints and report the actual target column.
//!
//! [`unrepeatable_returning_source`] decides whether a write source may be
//! evaluated a second time for `RETURNING`: the returned rows come from that
//! second evaluation, so it must produce the rows the write consumed.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::Column;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result, TableReference};
use datafusion::logical_expr::logical_plan::builder::LogicalPlanBuilder;
use datafusion::logical_expr::{
    Cast, Expr, ExprSchemable, LogicalPlan, Union, Values, Volatility,
};

/// Why a write source cannot be evaluated again for `RETURNING` with the
/// same result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnrepeatableSource {
    /// It reads a table. A plain INSERT pins no snapshot and an upsert pins
    /// only its target, so another commit can land between the two reads;
    /// even a pinned scan can return rows in another order, which changes
    /// what an unordered `LIMIT` or `DISTINCT ON` picks.
    ReadsTable,
    /// It calls a function that is not immutable (`random()`, and `now()`,
    /// whose second evaluation sees a later time) or holds a subquery.
    Reevaluates,
}

/// The cause, worded to complete a refusal such as "INSERT ... RETURNING with
/// {cause} is not supported", so every write that refuses it says the same.
impl std::fmt::Display for UnrepeatableSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ReadsTable => "a source that reads a table",
            Self::Reevaluates => {
                "a volatile or stable function or a subquery in its source"
            }
        })
    }
}

/// Whether `source`, the input of a write, could produce other rows when it
/// is evaluated again for `RETURNING`.
pub fn unrepeatable_returning_source(source: &LogicalPlan) -> Option<UnrepeatableSource> {
    let reads_table = source
        .exists(|node| Ok(matches!(node, LogicalPlan::TableScan(_))))
        .expect("the visitor never fails");
    if reads_table {
        return Some(UnrepeatableSource::ReadsTable);
    }
    let reevaluates = source
        .exists(|node| Ok(node.expressions().iter().any(reevaluates_differently)))
        .expect("the visitor never fails");
    reevaluates.then_some(UnrepeatableSource::Reevaluates)
}

/// Whether evaluating `expr` again could give a different value: it calls a
/// function that is not immutable or holds a subquery.
pub fn reevaluates_differently(expr: &Expr) -> bool {
    expr.exists(|node| {
        Ok(match node {
            Expr::ScalarFunction(function) => {
                function.func.signature().volatility != Volatility::Immutable
            }
            Expr::ScalarSubquery(_)
            | Expr::Exists(_)
            | Expr::InSubquery(_)
            | Expr::SetComparison(_) => true,
            _ => false,
        })
    })
    .expect("the visitor never fails")
}

/// Normalize `Values` sources before Arrow builds their batches.
pub fn cast_values_to_declared_types(plan: LogicalPlan) -> Result<LogicalPlan> {
    Ok(rewrite_values(plan)?.data)
}

fn rewrite_values(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::Values(values) = plan {
        return cast_values(values);
    }
    let rewritten = plan.map_children(rewrite_values)?;
    if rewritten.transformed {
        rewritten.map_data(|plan| match plan {
            // DataFusion retains the old Union schema when widths match.
            // The analyzer may not yet have coerced the input types.
            LogicalPlan::Union(union) => {
                Union::try_new_with_loose_types(union.inputs).map(LogicalPlan::Union)
            }
            other => other.recompute_schema(),
        })
    } else {
        Ok(rewritten)
    }
}

fn cast_values(mut values: Values) -> Result<Transformed<LogicalPlan>> {
    let restore_list_metadata = values
        .schema
        .fields()
        .iter()
        .any(|field| has_list_metadata(field.data_type()));
    if !restore_list_metadata && values.schema.fields().iter().all(|f| f.is_nullable()) {
        return Ok(Transformed::no(LogicalPlan::Values(values)));
    }

    let physical_fields: Vec<(Option<TableReference>, Arc<Field>)> = values
        .schema
        .iter()
        .map(|(qualifier, field)| {
            let strip_metadata =
                restore_list_metadata && has_list_metadata(field.data_type());
            let physical = if strip_metadata {
                Arc::new(physical_field(field.as_ref()).with_nullable(true))
            } else if !field.is_nullable() {
                Arc::new(field.as_ref().clone().with_nullable(true))
            } else {
                Arc::clone(field)
            };
            (qualifier.cloned(), physical)
        })
        .collect();
    let physical_schema =
        DFSchema::new_with_metadata(physical_fields, values.schema.metadata().clone())?;

    if !restore_list_metadata {
        values.schema = Arc::new(physical_schema);
        return Ok(Transformed::yes(LogicalPlan::Values(values)));
    }

    let declared = std::mem::replace(&mut values.schema, Arc::new(physical_schema));
    for row in &mut values.values {
        for (index, expression) in row.iter_mut().enumerate() {
            let physical = values.schema.field(index).data_type().clone();
            if expression.get_type(&values.schema)? != physical {
                *expression =
                    Expr::Cast(Cast::new(Box::new(expression.clone()), physical));
            }
        }
    }

    let projections = declared
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let (qualifier, source) = values.schema.qualified_field(index);
            let column = Expr::Column(match qualifier {
                Some(qualifier) => Column::new(Some(qualifier.clone()), source.name()),
                None => Column::new_unqualified(source.name()),
            });
            // Bound parameters can differ from the declared type even in
            // columns whose list metadata did not need stripping.
            let target = if field.is_nullable() {
                Arc::clone(field)
            } else {
                Arc::new(field.as_ref().clone().with_nullable(true))
            };
            Expr::Cast(Cast::new_from_field(Box::new(column), target)).alias(field.name())
        })
        .collect::<Vec<_>>();
    LogicalPlanBuilder::from(LogicalPlan::Values(values))
        .project(projections)?
        .build()
        .map(Transformed::yes)
}

/// True when the type is a list whose element field still carries metadata.
fn has_list_metadata(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(inner)
        | DataType::LargeList(inner)
        | DataType::FixedSizeList(inner, _)
        | DataType::ListView(inner)
        | DataType::LargeListView(inner) => {
            !inner.metadata().is_empty() || has_list_metadata(inner.data_type())
        }
        _ => false,
    }
}

fn physical_data_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(inner) => DataType::List(Arc::new(physical_field(inner))),
        DataType::LargeList(inner) => {
            DataType::LargeList(Arc::new(physical_field(inner)))
        }
        DataType::FixedSizeList(inner, size) => {
            DataType::FixedSizeList(Arc::new(physical_field(inner)), *size)
        }
        DataType::ListView(inner) => DataType::ListView(Arc::new(physical_field(inner))),
        DataType::LargeListView(inner) => {
            DataType::LargeListView(Arc::new(physical_field(inner)))
        }
        other => other.clone(),
    }
}

fn physical_field(field: &Field) -> Field {
    Field::new(
        field.name(),
        physical_data_type(field.data_type()),
        field.is_nullable(),
    )
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::prelude::SessionContext;

    use super::UnrepeatableSource::{ReadsTable, Reevaluates};
    use super::*;

    #[tokio::test]
    async fn returning_sources_are_classified_and_worded() {
        let ctx = SessionContext::new();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        ctx.register_batch("t", batch).unwrap();
        for (sql, expected) in [
            ("SELECT 1, 'a'", None),
            ("SELECT CAST(2 AS INTEGER) + 1", None),
            ("SELECT x FROM t", Some(ReadsTable)),
            ("SELECT x + 1 FROM t LIMIT 1", Some(ReadsTable)),
            ("SELECT random()", Some(Reevaluates)),
            ("SELECT now()", Some(Reevaluates)),
            ("SELECT (SELECT max(x) FROM t)", Some(Reevaluates)),
            ("SELECT 1 WHERE EXISTS (SELECT 1 FROM t)", Some(Reevaluates)),
        ] {
            // The unoptimized plan, as the write paths classify it.
            let plan = ctx.state().create_logical_plan(sql).await.unwrap();
            assert_eq!(unrepeatable_returning_source(&plan), expected, "{sql}");
        }
        // Each write completes its own refusal with these words.
        assert_eq!(ReadsTable.to_string(), "a source that reads a table");
        assert_eq!(
            Reevaluates.to_string(),
            "a volatile or stable function or a subquery in its source"
        );
    }
}
