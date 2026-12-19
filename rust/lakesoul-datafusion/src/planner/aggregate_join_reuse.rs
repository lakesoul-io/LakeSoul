// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Reuse an existence-subquery aggregate in an outer aggregate.
//!
//! A common TPC-H-style shape aggregates a fact table, keeps the groups that
//! pass an `IN (SELECT ... GROUP BY key HAVING sum(x) > ...)` existence test,
//! joins the fact table again on the same key, and sums the same measure:
//!
//! ```text
//! Aggregate(group by [..., k, ...], sum(x))
//!   InnerJoin(k = f.k)
//!     LeftSemi(L, Filter(sum(x) > c, Aggregate(group by k, sum(x), F)))
//!     F
//! ```
//!
//! The outer join with `F` only re-derives the per-key sum already computed
//! by the existence subquery.  When `L` is unique on `k` (so the outer group
//! contains one row per `k`), this rule carries the subquery's `sum(x)`
//! through `L` and replaces the outer `sum(x)` with `max(carried)` over the
//! same groups.  The outer fact scan disappears entirely.
//!
//! The rule only fires when every condition needed for exact equivalence is
//! checked: the same base table and measure, no filters on either fact scan,
//! a single-key grouped aggregate, unique preserved key, matching result type,
//! and plain inner joins/projections on the path that carries the value.

use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, DFSchema, Result as DFResult, TableReference};
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::expr::Alias;
use datafusion::logical_expr::{
    Aggregate, Expr, Filter, Join, JoinType, LogicalPlan, Projection, SubqueryAlias,
    TableScan,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use crate::datasource::table_provider::LakeSoulTableProvider;

const CARRIED_SUM_COLUMN: &str = "__lakesoul_reused_sum";

#[derive(Debug, Default)]
pub struct AggregateJoinReuseRule;

impl OptimizerRule for AggregateJoinReuseRule {
    fn name(&self) -> &str {
        "lakesoul_aggregate_join_reuse"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        if ivm_session_enabled(config) {
            return Ok(Transformed::no(plan));
        }
        let LogicalPlan::Aggregate(outer) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let Some(rewritten) = rewrite_outer_aggregate(outer, &plan)? else {
            return Ok(Transformed::no(plan));
        };
        Ok(Transformed::yes(rewritten))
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

fn strip_alias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => strip_alias(&alias.expr),
        _ => expr,
    }
}

fn sum_argument(expr: &Expr) -> Option<&Column> {
    let Expr::AggregateFunction(function) = strip_alias(expr) else {
        return None;
    };
    if !function.func.name().eq_ignore_ascii_case("sum")
        || function.params.distinct
        || function.params.filter.is_some()
        || !function.params.order_by.is_empty()
        || function.params.args.len() != 1
    {
        return None;
    }
    let Expr::Column(column) = strip_alias(&function.params.args[0]) else {
        return None;
    };
    Some(column)
}

fn resolve_column(schema: &DFSchema, column: &Column) -> Option<Column> {
    if schema.has_column(column) {
        return Some(column.clone());
    }
    let mut found = None;
    for index in 0..schema.fields().len() {
        let (qualifier, field) = schema.qualified_field(index);
        if field.name() != &column.name {
            continue;
        }
        if column.relation.is_some() && qualifier != column.relation.as_ref() {
            continue;
        }
        if found.is_some() {
            return None;
        }
        found = Some(Column::new(qualifier.cloned(), field.name()));
    }
    found
}

fn column_at(schema: &DFSchema, index: usize) -> Column {
    let (qualifier, field) = schema.qualified_field(index);
    Column::new(qualifier.cloned(), field.name())
}

fn rewrite_outer_aggregate(
    outer: &Aggregate,
    original_plan: &LogicalPlan,
) -> DFResult<Option<LogicalPlan>> {
    if outer.aggr_expr.len() != 1 || outer.group_expr.len() < 2 {
        return Ok(None);
    }
    let Some(quantity_column) = sum_argument(&outer.aggr_expr[0]) else {
        return Ok(None);
    };
    let aggr_field_index = outer.group_expr.len();
    let (aggr_qualifier, aggr_field) = outer.schema.qualified_field(aggr_field_index);
    let outer_result_type = aggr_field.data_type();

    let LogicalPlan::Projection(top_projection) = outer.input.as_ref() else {
        return Ok(None);
    };
    if !top_projection
        .expr
        .iter()
        .all(|expr| matches!(strip_alias(expr), Expr::Column(_)))
    {
        return Ok(None);
    }
    let LogicalPlan::Join(top_join) = top_projection.input.as_ref() else {
        return Ok(None);
    };
    if top_join.join_type != JoinType::Inner
        || top_join.filter.is_some()
        || top_join.null_aware
        || top_join.on.len() != 1
    {
        return Ok(None);
    }
    let (Expr::Column(left_key), Expr::Column(right_key)) =
        (&top_join.on[0].0, &top_join.on[0].1)
    else {
        return Ok(None);
    };
    let LogicalPlan::TableScan(outer_fact_scan) = top_join.right.as_ref() else {
        return Ok(None);
    };
    if !outer_fact_scan.filters.is_empty()
        || outer_fact_scan.fetch.is_some()
        || outer_fact_scan.skip.is_some()
        || resolve_column(&outer_fact_scan.projected_schema, quantity_column).is_none()
        || resolve_column(&outer_fact_scan.projected_schema, right_key).is_none()
    {
        return Ok(None);
    }
    let group_has_key = outer.group_expr.iter().any(|expr| {
        let Expr::Column(column) = strip_alias(expr) else {
            return false;
        };
        column == left_key
            || (column.name == left_key.name
                && column.relation.is_none()
                && resolve_column(top_join.left.schema(), column).is_some())
    });
    if !group_has_key {
        return Ok(None);
    }
    if !plan_unique_on(&top_join.left, left_key) {
        return Ok(None);
    }

    let Some(new_left) = inject_carried_sum(
        &top_join.left,
        left_key,
        right_key,
        quantity_column,
        outer_fact_scan,
        outer_result_type,
    )?
    else {
        return Ok(None);
    };
    let Some(carried_column) = carried_sum_column(new_left.schema()) else {
        return Ok(None);
    };
    if !new_left
        .schema()
        .field_with_name(None, CARRIED_SUM_COLUMN)
        .is_ok()
    {
        return Ok(None);
    }
    let max_expr =
        datafusion::functions_aggregate::min_max::max(Expr::Column(carried_column));
    let new_aggr = if let Some(qualifier) = aggr_qualifier {
        Expr::Alias(Alias::new(
            max_expr,
            Some(qualifier.clone()),
            aggr_field.name(),
        ))
    } else {
        Expr::Alias(Alias::new(
            max_expr,
            None::<TableReference>,
            aggr_field.name(),
        ))
    };
    let Ok(new_aggregate) =
        Aggregate::try_new(Arc::new(new_left), outer.group_expr.clone(), vec![new_aggr])
    else {
        return Ok(None);
    };
    if !schema_matches(&new_aggregate.schema, original_plan.schema()) {
        return Ok(None);
    }
    Ok(Some(LogicalPlan::Aggregate(new_aggregate)))
}

fn carried_sum_column(schema: &DFSchema) -> Option<Column> {
    let mut found = None;
    for index in 0..schema.fields().len() {
        let (qualifier, field) = schema.qualified_field(index);
        if field.name() == CARRIED_SUM_COLUMN {
            if found.is_some() {
                return None;
            }
            found = Some(Column::new(qualifier.cloned(), field.name()));
        }
    }
    found
}

fn schema_matches(left: &DFSchema, right: &DFSchema) -> bool {
    left.fields().len() == right.fields().len()
        && (0..left.fields().len()).all(|index| {
            let (lq, lf) = left.qualified_field(index);
            let (rq, rf) = right.qualified_field(index);
            lq == rq && lf == rf
        })
}

fn inject_carried_sum(
    plan: &LogicalPlan,
    outer_key: &Column,
    fact_key: &Column,
    quantity_column: &Column,
    outer_fact_scan: &TableScan,
    result_type: &datafusion::arrow::datatypes::DataType,
) -> DFResult<Option<LogicalPlan>> {
    match plan {
        LogicalPlan::Projection(projection) => {
            let Some(new_input) = inject_carried_sum(
                &projection.input,
                outer_key,
                fact_key,
                quantity_column,
                outer_fact_scan,
                result_type,
            )?
            else {
                return Ok(None);
            };
            let Some(carried) = carried_sum_column(new_input.schema()) else {
                return Ok(None);
            };
            let mut exprs = projection.expr.clone();
            exprs.push(Expr::Column(carried));
            let Ok(rebuilt) = Projection::try_new(exprs, Arc::new(new_input)) else {
                return Ok(None);
            };
            if rebuilt.schema.fields().len() != projection.schema.fields().len() + 1 {
                return Ok(None);
            }
            for index in 0..projection.schema.fields().len() {
                let (lq, lf) = projection.schema.qualified_field(index);
                let (rq, rf) = rebuilt.schema.qualified_field(index);
                if lq != rq || lf != rf {
                    return Ok(None);
                }
            }
            Ok(Some(LogicalPlan::Projection(rebuilt)))
        }
        LogicalPlan::Filter(filter) => {
            let Some(new_input) = inject_carried_sum(
                &filter.input,
                outer_key,
                fact_key,
                quantity_column,
                outer_fact_scan,
                result_type,
            )?
            else {
                return Ok(None);
            };
            let Ok(rebuilt) =
                Filter::try_new(filter.predicate.clone(), Arc::new(new_input))
            else {
                return Ok(None);
            };
            Ok(Some(LogicalPlan::Filter(rebuilt)))
        }
        LogicalPlan::Join(join) => {
            if join.join_type == JoinType::LeftSemi {
                // `outer_key` is the preserved key; the fact-side key is
                // supplied by the caller as `fact_key`.
                return build_reused_semi(
                    join,
                    outer_key,
                    fact_key,
                    quantity_column,
                    outer_fact_scan,
                    result_type,
                );
            }
            if join.join_type != JoinType::Inner
                || join.filter.is_some()
                || join.null_aware
            {
                return Ok(None);
            }
            if let Some(new_left) = inject_carried_sum(
                &join.left,
                outer_key,
                fact_key,
                quantity_column,
                outer_fact_scan,
                result_type,
            )? {
                let Ok(rebuilt) = Join::try_new(
                    Arc::new(new_left),
                    Arc::clone(&join.right),
                    join.on.clone(),
                    None,
                    join.join_type,
                    join.join_constraint,
                    join.null_equality,
                    false,
                ) else {
                    return Ok(None);
                };
                return Ok(Some(LogicalPlan::Join(rebuilt)));
            }
            if let Some(new_right) = inject_carried_sum(
                &join.right,
                outer_key,
                fact_key,
                quantity_column,
                outer_fact_scan,
                result_type,
            )? {
                let Ok(rebuilt) = Join::try_new(
                    Arc::clone(&join.left),
                    Arc::new(new_right),
                    join.on.clone(),
                    None,
                    join.join_type,
                    join.join_constraint,
                    join.null_equality,
                    false,
                ) else {
                    return Ok(None);
                };
                return Ok(Some(LogicalPlan::Join(rebuilt)));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

fn build_reused_semi(
    semi: &Join,
    outer_key: &Column,
    fact_key: &Column,
    quantity_column: &Column,
    outer_fact_scan: &TableScan,
    result_type: &datafusion::arrow::datatypes::DataType,
) -> DFResult<Option<LogicalPlan>> {
    if semi.filter.is_some() || semi.null_aware || semi.on.len() != 1 {
        return Ok(None);
    }
    let (Expr::Column(semi_left_key), Expr::Column(semi_right_key)) =
        (&semi.on[0].0, &semi.on[0].1)
    else {
        return Ok(None);
    };
    if semi_left_key != outer_key {
        return Ok(None);
    }
    let LogicalPlan::TableScan(preserved_scan) = semi.left.as_ref() else {
        return Ok(None);
    };
    if resolve_column(&preserved_scan.projected_schema, outer_key).is_none() {
        return Ok(None);
    }
    if !plan_unique_on(&semi.left, outer_key) {
        return Ok(None);
    }

    // Peel aliases and column-only projections that feed the existence join.
    let mut right: &LogicalPlan = &semi.right;
    while let LogicalPlan::SubqueryAlias(alias) = right {
        right = alias.input.as_ref();
    }
    while let LogicalPlan::Projection(projection) = right {
        if !projection
            .expr
            .iter()
            .all(|expr| matches!(strip_alias(expr), Expr::Column(_)))
        {
            return Ok(None);
        }
        right = projection.input.as_ref();
    }
    let carry_plan = right.clone();
    let aggregate = match right {
        LogicalPlan::Filter(Filter { input, .. }) => match input.as_ref() {
            LogicalPlan::Aggregate(aggregate) => aggregate,
            _ => {
                return Ok(None);
            }
        },
        LogicalPlan::Aggregate(aggregate) => aggregate,
        _ => {
            return Ok(None);
        }
    };
    if aggregate.group_expr.len() != 1 || aggregate.aggr_expr.len() != 1 {
        return Ok(None);
    }
    let Expr::Column(group_column) = strip_alias(&aggregate.group_expr[0]) else {
        return Ok(None);
    };
    if group_column.name != semi_right_key.name {
        return Ok(None);
    }
    let Some(inner_sum_column) = sum_argument(&aggregate.aggr_expr[0]) else {
        return Ok(None);
    };
    if inner_sum_column.name != quantity_column.name {
        return Ok(None);
    }
    let LogicalPlan::TableScan(inner_fact_scan) = aggregate.input.as_ref() else {
        return Ok(None);
    };
    if !same_scan_table(outer_fact_scan, inner_fact_scan)
        || !inner_fact_scan.filters.is_empty()
        || inner_fact_scan.fetch.is_some()
        || inner_fact_scan.skip.is_some()
    {
        return Ok(None);
    }
    let Some(inner_group_key) =
        resolve_column(&inner_fact_scan.projected_schema, group_column)
    else {
        return Ok(None);
    };
    let Some(inner_sum_key) =
        resolve_column(&inner_fact_scan.projected_schema, inner_sum_column)
    else {
        return Ok(None);
    };
    // The outer join's fact-side key must be the same fact column as the
    // existence subquery's group key; otherwise the outer join matches a
    // different set of fact rows than the carried sum.
    let Some(outer_fact_key) =
        resolve_column(&outer_fact_scan.projected_schema, fact_key)
    else {
        return Ok(None);
    };
    let Some(outer_quantity) =
        resolve_column(&outer_fact_scan.projected_schema, quantity_column)
    else {
        return Ok(None);
    };
    if outer_fact_key.name != inner_group_key.name
        || outer_quantity.name != inner_sum_key.name
    {
        return Ok(None);
    }
    let sum_field = aggregate.schema.field(1);
    if sum_field.data_type() != result_type {
        return Ok(None);
    }
    let right_key_column = column_at(carry_plan.schema(), 0);

    let Some(left_key) = resolve_column(semi.left.schema(), semi_left_key) else {
        return Ok(None);
    };
    let Ok(inner_join) = Join::try_new(
        Arc::clone(&semi.left),
        Arc::new(carry_plan),
        vec![(Expr::Column(left_key), Expr::Column(right_key_column))],
        None,
        JoinType::Inner,
        semi.join_constraint,
        semi.null_equality,
        false,
    ) else {
        return Ok(None);
    };
    let left_len = semi.left.schema().fields().len();
    let mut exprs = Vec::with_capacity(left_len + 1);
    for index in 0..left_len {
        exprs.push(Expr::Column(column_at(&inner_join.schema, index)));
    }
    let carried_in_join = column_at(&inner_join.schema, left_len + 1);
    exprs.push(Expr::Alias(Alias::new(
        Expr::Column(carried_in_join),
        None::<TableReference>,
        CARRIED_SUM_COLUMN,
    )));
    let Ok(projection) =
        Projection::try_new(exprs, Arc::new(LogicalPlan::Join(inner_join)))
    else {
        return Ok(None);
    };
    Ok(Some(LogicalPlan::Projection(projection)))
}

/// Whether two scans read the same LakeSoul table (and table instance).
fn same_scan_table(left: &TableScan, right: &TableScan) -> bool {
    if left.table_name != right.table_name {
        return false;
    }
    let (Ok(left_provider), Ok(right_provider)) = (
        source_as_provider(&left.source),
        source_as_provider(&right.source),
    ) else {
        return false;
    };
    match (
        left_provider.downcast_ref::<LakeSoulTableProvider>(),
        right_provider.downcast_ref::<LakeSoulTableProvider>(),
    ) {
        (Some(left), Some(right)) => {
            left.table_info.table_id == right.table_info.table_id
        }
        _ => false,
    }
}

/// Whether a single-column primary key is globally unique.  LakeSoul primary
/// keys are unique only within a range partition, so the key must also cover
/// every range-partition column.
fn single_key_is_globally_unique(provider: &LakeSoulTableProvider, column: &str) -> bool {
    provider.primary_keys.len() == 1
        && provider.primary_keys[0] == column
        && provider
            .range_partitions
            .iter()
            .all(|partition| partition == column)
}

fn plan_unique_on(plan: &LogicalPlan, key: &Column) -> bool {
    match plan {
        LogicalPlan::Projection(projection) => {
            let Some(column) = resolve_column(&projection.schema, key) else {
                return false;
            };
            let Ok(index) = projection.schema.index_of_column(&column) else {
                return false;
            };
            let Some(Expr::Column(inner)) = projection.expr.get(index).map(strip_alias)
            else {
                return false;
            };
            let Some(inner) = resolve_column(projection.input.schema(), inner) else {
                return false;
            };
            plan_unique_on(&projection.input, &inner)
        }
        LogicalPlan::SubqueryAlias(SubqueryAlias { input, schema, .. }) => {
            let Some(column) = resolve_column(schema, key) else {
                return false;
            };
            let Ok(index) = schema.index_of_column(&column) else {
                return false;
            };
            let (qualifier, field) = input.schema().qualified_field(index);
            let inner = Column::new(qualifier.cloned(), field.name());
            plan_unique_on(input, &inner)
        }
        LogicalPlan::Filter(filter) => {
            let Some(inner) = resolve_column(filter.input.schema(), key) else {
                return false;
            };
            plan_unique_on(&filter.input, &inner)
        }
        LogicalPlan::Join(join) if join.join_type == JoinType::LeftSemi => {
            if !join.left.schema().has_column(key)
                && resolve_column(join.left.schema(), key).is_none()
            {
                return false;
            }
            let Some(inner) = resolve_column(join.left.schema(), key) else {
                return false;
            };
            plan_unique_on(&join.left, &inner)
        }
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => {
            if join.on.len() != 1 || join.null_aware {
                return false;
            }
            let (Expr::Column(on_left), Expr::Column(on_right)) =
                (&join.on[0].0, &join.on[0].1)
            else {
                return false;
            };
            let key_in_left = resolve_column(join.left.schema(), key);
            let key_in_right = resolve_column(join.right.schema(), key);
            match (key_in_left, key_in_right) {
                (Some(left_key), None) => {
                    let Some(_on_left) = resolve_column(join.left.schema(), on_left)
                    else {
                        return false;
                    };
                    let Some(on_right) = resolve_column(join.right.schema(), on_right)
                    else {
                        return false;
                    };
                    plan_unique_on(&join.left, &left_key)
                        && plan_unique_on(&join.right, &on_right)
                }
                (None, Some(right_key)) => {
                    let Some(on_left) = resolve_column(join.left.schema(), on_left)
                    else {
                        return false;
                    };
                    let Some(_on_right) = resolve_column(join.right.schema(), on_right)
                    else {
                        return false;
                    };
                    plan_unique_on(&join.right, &right_key)
                        && plan_unique_on(&join.left, &on_left)
                }
                _ => false,
            }
        }
        LogicalPlan::TableScan(scan) => {
            let Some(column) = resolve_column(&scan.projected_schema, key) else {
                return false;
            };
            let Ok(provider) = source_as_provider(&scan.source) else {
                return false;
            };
            let Some(provider) = provider.downcast_ref::<LakeSoulTableProvider>() else {
                return false;
            };
            single_key_is_globally_unique(provider, &column.name)
        }
        _ => false,
    }
}
