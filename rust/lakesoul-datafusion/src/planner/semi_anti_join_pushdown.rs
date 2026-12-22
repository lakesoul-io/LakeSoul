// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Push uncorrelated existence joins below inner joins.
//!
//! A semi/anti join whose condition only touches one side of an inner join
//! can filter that side before the inner join runs:
//!
//! ```text
//! SemiJoin(InnerJoin(A, B), S)  ->  InnerJoin(SemiJoin(A, S), B)
//! ```
//!
//! when the existence condition only references columns of `A`.  This is
//! exact because the existence test does not depend on `B`, and it prevents
//! the inner join from materializing or sorting the full `A ⋈ B` result
//! before a highly selective semi/anti filter is applied.  We only push joins
//! without a residual join filter for now; filtered correlated subqueries are
//! left untouched.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::Column;
use datafusion::common::Result as DFResult;
use datafusion::common::tree_node::Transformed;
use datafusion::logical_expr::{
    Aggregate, Expr, Join, JoinType, LogicalPlan, Projection, SubqueryAlias,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use crate::planner::determinism::plan_is_repeatable;

#[derive(Debug, Default)]
pub struct SemiAntiJoinPushdownRule;

impl OptimizerRule for SemiAntiJoinPushdownRule {
    fn name(&self) -> &str {
        "lakesoul_semi_anti_join_pushdown"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = &plan else {
            return Ok(Transformed::no(plan));
        };
        if !matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            || join.null_aware
        {
            return Ok(Transformed::no(plan));
        }
        if join.filter.is_none()
            && let Some(pushed) = push_down(join)?
        {
            return Ok(Transformed::yes(pushed));
        }
        // The aggregate pushdown creates a nested derived semi step whose
        // column layout the IVM analyzer does not need for the existence
        // joins it cuts below inner joins; keep that path for host queries.
        if ivm_session_enabled(config) {
            return Ok(Transformed::no(plan));
        }
        let Some(pushed) = push_into_aggregate(join)? else {
            return Ok(Transformed::no(plan));
        };
        Ok(Transformed::yes(pushed))
    }
}

fn ivm_session_enabled(config: &dyn OptimizerConfig) -> bool {
    config
        .options()
        .extensions
        .iter()
        .any(|(prefix, extension)| {
            prefix == "lakesoul_ivm"
                && extension.entries().iter().any(|entry| {
                    entry.key == "enabled"
                        && entry
                            .value
                            .as_deref()
                            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
                })
        })
}

fn push_down(join: &Join) -> DFResult<Option<LogicalPlan>> {
    // Peel simple column projections from the preserved input.  Any other
    // projection shape is left alone so expression replacement stays exact.
    let mut projections: Vec<Projection> = Vec::new();
    let mut current = Arc::clone(&join.left);
    while let LogicalPlan::Projection(projection) = current.as_ref() {
        if projection
            .expr
            .iter()
            .all(|expr| matches!(expr, Expr::Column(_)))
        {
            projections.push(projection.clone());
            current = Arc::clone(&projection.input);
        } else {
            break;
        }
    }
    let LogicalPlan::Join(inner) = current.as_ref() else {
        return Ok(None);
    };
    if inner.join_type != JoinType::Inner || inner.null_aware {
        return Ok(None);
    }

    let mut resolved_on = Vec::with_capacity(join.on.len());
    let mut referenced: HashSet<Column> = HashSet::new();
    for (left_expr, right_expr) in &join.on {
        let mut mapped = left_expr.clone();
        for projection in &projections {
            let Expr::Column(column) = &mapped else {
                return Ok(None);
            };
            let Ok(index) = projection.schema.index_of_column(column) else {
                return Ok(None);
            };
            let Some(expr) = projection.expr.get(index) else {
                return Ok(None);
            };
            mapped = expr.clone();
        }
        if !matches!(mapped, Expr::Column(_)) {
            return Ok(None);
        }
        referenced.extend(mapped.column_refs().into_iter().cloned());
        resolved_on.push((mapped, right_expr.clone()));
    }
    if referenced.is_empty() {
        return Ok(None);
    }
    let in_left = referenced
        .iter()
        .all(|column| inner.left.schema().has_column(column));
    let in_right = referenced
        .iter()
        .all(|column| inner.right.schema().has_column(column));
    let push_left = match (in_left, in_right) {
        (true, false) => true,
        (false, true) => false,
        _ => return Ok(None),
    };

    let side = if push_left {
        Arc::clone(&inner.left)
    } else {
        Arc::clone(&inner.right)
    };
    let new_semi = Join::try_new(
        side,
        Arc::clone(&join.right),
        resolved_on,
        None,
        join.join_type,
        join.join_constraint,
        join.null_equality,
        false,
    )?;
    let mut new_inner = inner.clone();
    if push_left {
        new_inner.left = Arc::new(LogicalPlan::Join(new_semi));
    } else {
        new_inner.right = Arc::new(LogicalPlan::Join(new_semi));
    }
    let mut rebuilt: Arc<LogicalPlan> = Arc::new(LogicalPlan::Join(new_inner));
    for projection in projections.iter().rev() {
        let rebuilt_projection =
            Projection::try_new(projection.expr.clone(), Arc::clone(&rebuilt))?;
        rebuilt = Arc::new(LogicalPlan::Projection(rebuilt_projection));
    }
    Ok(Some((*rebuilt).clone()))
}

enum RightWrapper {
    Alias(SubqueryAlias),
    Projection(Projection),
}

/// Restrict a grouped aggregate on the right of an existence join to the
/// group keys that the left side can produce.
///
/// For a shape like
///
/// ```text
/// LeftSemi(InnerJoin(A, B) on A.k = B.k, Aggregate(group by k over R))
/// ```
///
/// every output row's key comes from `A` (which may be a filtered dimension).
/// Adding `SemiJoin(R, A on R.k = A.k)` below the aggregate drops groups that
/// can never match before the expensive aggregation runs.  The aggregate's
/// output values are unchanged for the remaining groups.
fn push_into_aggregate(join: &Join) -> DFResult<Option<LogicalPlan>> {
    if join.on.len() != 1 {
        return Ok(None);
    }
    let (left_expr, right_expr) = &join.on[0];

    // Resolve the existence key into the grouped aggregate on the right.
    let Expr::Column(right_column) = right_expr else {
        return Ok(None);
    };
    let mut right = Arc::clone(&join.right);
    let mut right_index = match right.schema().index_of_column(right_column) {
        Ok(index) => index,
        Err(_) => return Ok(None),
    };
    let mut wrappers = Vec::new();
    let (aggregate, group_expr) = loop {
        match right.as_ref() {
            LogicalPlan::SubqueryAlias(alias) => {
                wrappers.push(RightWrapper::Alias(alias.clone()));
                right = Arc::clone(&alias.input);
            }
            LogicalPlan::Projection(projection) => {
                wrappers.push(RightWrapper::Projection(projection.clone()));
                let Some(Expr::Column(column)) = projection.expr.get(right_index) else {
                    return Ok(None);
                };
                right_index = match projection.input.schema().index_of_column(column) {
                    Ok(index) => index,
                    Err(_) => return Ok(None),
                };
                right = Arc::clone(&projection.input);
            }
            LogicalPlan::Aggregate(aggregate) => {
                if right_index >= aggregate.group_expr.len() {
                    return Ok(None);
                }
                break (aggregate.clone(), aggregate.group_expr[right_index].clone());
            }
            _ => return Ok(None),
        }
    };
    if aggregate
        .group_expr
        .iter()
        .any(|expr| matches!(expr, Expr::GroupingSet(_)))
    {
        return Ok(None);
    }
    let Expr::Column(_) = group_expr else {
        return Ok(None);
    };
    if matches!(
        aggregate.input.as_ref(),
        LogicalPlan::Join(existing)
            if matches!(
                existing.join_type,
                JoinType::LeftSemi
                    | JoinType::RightSemi
                    | JoinType::LeftAnti
                    | JoinType::RightAnti
            )
    ) {
        return Ok(None);
    }

    // Find the filtered dimension side in the left plan that supplies the
    // existence key.
    let mut projections: Vec<Projection> = Vec::new();
    let mut left = Arc::clone(&join.left);
    while let LogicalPlan::Projection(projection) = left.as_ref() {
        if projection
            .expr
            .iter()
            .all(|expr| matches!(expr, Expr::Column(_)))
        {
            projections.push(projection.clone());
            left = Arc::clone(&projection.input);
        } else {
            break;
        }
    }
    let mut resolved_left = left_expr.clone();
    for projection in &projections {
        let Expr::Column(column) = &resolved_left else {
            return Ok(None);
        };
        let Ok(index) = projection.schema.index_of_column(column) else {
            return Ok(None);
        };
        let Some(Expr::Column(column)) = projection.expr.get(index) else {
            return Ok(None);
        };
        let Ok(index) = projection.input.schema().index_of_column(column) else {
            return Ok(None);
        };
        let (qualifier, field) = projection.input.schema().qualified_field(index);
        resolved_left = Expr::Column(Column::new(qualifier.cloned(), field.name()));
    }
    let LogicalPlan::Join(inner) = left.as_ref() else {
        return Ok(None);
    };
    if inner.join_type != JoinType::Inner {
        return Ok(None);
    }
    let Expr::Column(left_column) = &resolved_left else {
        return Ok(None);
    };
    let in_left = inner.left.schema().has_column(left_column);
    let in_right = inner.right.schema().has_column(left_column);
    let dimension = match (in_left, in_right) {
        (true, false) => Arc::clone(&inner.left),
        (false, true) => Arc::clone(&inner.right),
        _ => return Ok(None),
    };
    // The dimension subtree is copied below the aggregate while the original
    // copy remains under the inner join.  Volatile expressions would produce
    // two different row sets for the two copies.
    if !plan_is_repeatable(&dimension) {
        return Ok(None);
    }
    let dimension_key = Expr::Column(left_column.clone());
    let filtered_input = Join::try_new(
        Arc::clone(&aggregate.input),
        dimension,
        vec![(group_expr, dimension_key)],
        None,
        JoinType::LeftSemi,
        join.join_constraint,
        join.null_equality,
        false,
    )?;
    let new_aggregate = Aggregate::try_new_with_schema(
        Arc::new(LogicalPlan::Join(filtered_input)),
        aggregate.group_expr.clone(),
        aggregate.aggr_expr.clone(),
        Arc::clone(&aggregate.schema),
    )?;
    let mut rebuilt: Arc<LogicalPlan> = Arc::new(LogicalPlan::Aggregate(new_aggregate));
    for wrapper in wrappers.into_iter().rev() {
        let (expr, schema) = match &wrapper {
            RightWrapper::Alias(alias) => {
                rebuilt = Arc::new(LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                    rebuilt,
                    alias.alias.clone(),
                )?));
                continue;
            }
            RightWrapper::Projection(projection) => {
                (projection.expr.clone(), Arc::clone(&projection.schema))
            }
        };
        rebuilt = Arc::new(LogicalPlan::Projection(Projection::try_new_with_schema(
            expr, rebuilt, schema,
        )?));
    }
    let mut new_join = join.clone();
    new_join.right = rebuilt;
    Ok(Some(LogicalPlan::Join(new_join)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::prelude::SessionContext;

    fn batch(schema: Arc<Schema>, columns: Vec<Vec<i64>>) -> RecordBatch {
        RecordBatch::try_new(
            schema,
            columns
                .into_iter()
                .map(|values| Arc::new(Int64Array::from(values)) as _)
                .collect(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn pushes_semi_join_below_inner_join() {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rule(Arc::new(SemiAntiJoinPushdownRule))
            .build();
        let ctx = SessionContext::new_with_state(state);
        let table = |name: &str, columns: &[&str], rows: Vec<Vec<i64>>| {
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|name| Field::new(*name, DataType::Int64, false))
                    .collect::<Vec<_>>(),
            ));
            let batch = batch(Arc::clone(&schema), rows);
            ctx.register_batch(name, batch).unwrap();
        };
        table("a", &["k", "x"], vec![vec![1, 2], vec![10, 20]]);
        table("b", &["k", "y"], vec![vec![1, 2], vec![100, 200]]);
        table("s", &["x"], vec![vec![10]]);

        let df = ctx
            .sql(
                "SELECT a.x, b.y FROM a JOIN b ON a.k = b.k \
                 WHERE a.x IN (SELECT s.x FROM s)",
            )
            .await
            .unwrap();
        let plan = df.clone().into_optimized_plan().unwrap();
        let mut semi_left_table = None;
        plan.apply(|node| {
            if let LogicalPlan::Join(join) = node
                && join.join_type == JoinType::LeftSemi
            {
                let mut left = join.left.as_ref();
                while let LogicalPlan::Projection(projection) = left {
                    left = projection.input.as_ref();
                }
                if let LogicalPlan::TableScan(scan) = left {
                    semi_left_table = Some(scan.table_name.to_string());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(semi_left_table.as_deref(), Some("a"), "{plan}");
        let batches = df.collect().await.unwrap();
        let rows: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                let x = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let y = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|row| (x.value(row), y.value(row)))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(rows, vec![(10, 100)]);
    }
}
