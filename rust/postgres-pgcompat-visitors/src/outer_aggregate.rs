// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Aggregates of a scalar subquery that read columns of an enclosing query.
//!
//! In PostgreSQL an aggregate belongs to the innermost query whose columns its
//! arguments, `ORDER BY` or `FILTER` read, wherever it is written:
//!
//! ```sql
//! -- The outer query aggregates: one row, counting rows of `o`.
//! SELECT (SELECT count(*) FILTER (WHERE o.c <> 0) FROM i) FROM o;
//! -- The subquery aggregates: one row per row of `o`, counting rows of `i`.
//! SELECT (SELECT count(i.x) FILTER (WHERE o.c <> 0) FROM i) FROM o;
//! ```
//!
//! DataFusion always plans the aggregate where it is written, and has no
//! physical plan for an aggregate with an outer reference. This rule works on
//! the logical plan, where every column is already resolved, and rewrites both
//! forms to plans DataFusion can execute:
//!
//! ```sql
//! SELECT CASE WHEN (SELECT true FROM i) THEN count(*) FILTER (WHERE c <> 0) END
//! FROM o;
//! SELECT CASE WHEN c <> 0 THEN (SELECT count(x) FROM i)
//!             ELSE (SELECT count(x) FROM <no rows>) END
//! FROM o;
//! ```
//!
//! `(SELECT true FROM i)` keeps what the subquery's own rows decide: NULL for no
//! row and an error for more than one.
//!
//! Plans without such an aggregate are returned as they are, so no query that
//! could run before is planned differently. A shape the rule does not cover is
//! left alone as well and keeps DataFusion's error. So is the whole statement if
//! a rewritten subquery would skip a query level, which DataFusion cannot plan.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, Result, Spans};
use datafusion::logical_expr::expr::{
    AggregateFunction, Case, Exists, InSubquery, SetComparison,
};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{
    Aggregate, Distinct, EmptyRelation, Expr, ExprSchemable, Filter, Limit, LogicalPlan,
    Operator, Projection, Subquery, lit,
};
use datafusion::optimizer::AnalyzerRule;

/// See the module documentation. Runs after type coercion.
#[derive(Debug, Default)]
pub struct OuterReferenceAggregates;

impl AnalyzerRule for OuterReferenceAggregates {
    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        if !has_outer_reference_aggregate(&plan)? {
            return Ok(plan);
        }
        // Bottom-up, so an aggregate moves out one query at a time until it
        // reaches the query that owns it.
        let mut left_behind = Vec::new();
        let rewritten = plan
            .clone()
            .transform_up_with_subqueries(|node| rewrite_node(node, &mut left_behind))?
            .data;
        Ok(if has_stranded_value(&rewritten)? {
            plan
        } else {
            rewritten
        })
    }

    fn name(&self) -> &str {
        "outer_reference_aggregates"
    }
}

fn has_outer_reference_aggregate(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        found =
            matches!(node, LogicalPlan::Aggregate(aggregate) if reads_outer(aggregate));
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(found)
}

fn reads_outer(aggregate: &Aggregate) -> bool {
    aggregate.aggr_expr.iter().any(Expr::contains_outer)
}

/// Scope for scalar subqueries in the expressions the rule rewrites.
fn query_input(plan: &LogicalPlan) -> Option<&Arc<LogicalPlan>> {
    match plan {
        LogicalPlan::Projection(projection) => Some(&projection.input),
        LogicalPlan::Filter(filter) => Some(&filter.input),
        LogicalPlan::Aggregate(aggregate) => Some(&aggregate.input),
        _ => None,
    }
}

/// Replace the scalar subqueries in the expressions of one plan node. The node
/// is returned unchanged when the result would not be valid at its place.
///
/// `left_behind` collects the rewritten expressions that still refer to a query
/// further out, directly or from a subquery. Only those may be lifted from a
/// subquery that has no such aggregate itself; other subqueries of the statement
/// are none of our business.
fn rewrite_node(
    plan: LogicalPlan,
    left_behind: &mut Vec<Expr>,
) -> Result<Transformed<LogicalPlan>> {
    let Some(input) = query_input(&plan) else {
        return Ok(Transformed::no(plan));
    };
    let from = from_schema(input);
    let mut query = EnclosingQuery {
        from,
        aggregates: Vec::new(),
        left_behind,
    };
    let names = NamePreserver::new(&plan);
    let mut changed = Vec::new();
    let mut exprs = Vec::new();
    for expr in plan.expressions() {
        let name = names.save(&expr);
        let rewritten = expr.transform_down(|expr| query.replace_subquery(expr))?;
        changed.push(rewritten.transformed);
        exprs.push(name.restore(rewritten.data));
    }
    if !changed.contains(&true) {
        return Ok(Transformed::no(plan));
    }
    let new_input = if query.aggregates.is_empty() {
        input.as_ref().clone()
    } else {
        // Elsewhere, such as in WHERE, PostgreSQL refuses the aggregate too.
        let LogicalPlan::Projection(_) = &plan else {
            return Ok(Transformed::no(plan));
        };
        let Some(input) = add_aggregates(input, &query.aggregates)? else {
            return Ok(Transformed::no(plan));
        };
        input
    };
    if !columns_are_available(&exprs, from, new_input.schema())? {
        return Ok(Transformed::no(plan));
    }
    let rewritten = plan.with_new_exprs(exprs, vec![new_input])?;
    for (expr, changed) in rewritten.expressions().into_iter().zip(changed) {
        if changed && (expr.contains_outer() || skips_query(&expr, from)?) {
            left_behind.push(expr.unalias());
        }
    }
    Ok(Transformed::yes(rewritten))
}

/// Whether a subquery in `expr` reads a query further out than the one around
/// it, whose FROM clause is `from`.
fn skips_query(expr: &Expr, from: &DFSchema) -> Result<bool> {
    Ok(subquery_outer_columns(expr)?
        .iter()
        .any(|(_, column)| !has_field(from, column)))
}

/// Check every subquery boundary, including predicates in the original input
/// of a generated scalar subquery. Listing a reference on the scalar subquery
/// does not let DataFusion decorrelate it across an intervening query.
fn has_stranded_value(plan: &LogicalPlan) -> Result<bool> {
    let mut stranded = false;
    // EXISTS does not evaluate its SELECT list.
    let mut unread = Vec::new();
    plan.apply_with_subqueries(|node| {
        let Some(input) = query_input(node) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let from = from_schema(input);
        let is_unread = matches!(node, LogicalPlan::Projection(_))
            && unread.contains(&std::ptr::from_ref(node));
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                if let Expr::Exists(exists) = expr {
                    unread.push(Arc::as_ptr(&exists.subquery.subquery));
                }
                if !is_unread && let Some(subquery) = subquery_of(expr) {
                    stranded |= subquery.outer_ref_columns.iter().any(|reference| {
                        matches!(reference, Expr::OuterReferenceColumn(_, column)
                            if !has_field(from, column))
                    });
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(if stranded {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(stranded)
}

/// The aggregation a SELECT list or HAVING clause reads, if any.
fn aggregation(input: &LogicalPlan) -> Option<&Aggregate> {
    match input {
        LogicalPlan::Aggregate(aggregate) => Some(aggregate),
        LogicalPlan::Filter(filter) => aggregation(&filter.input),
        LogicalPlan::Window(window) => aggregation(&window.input),
        _ => None,
    }
}

/// The columns of a query's FROM clause, which its subqueries can refer to.
fn from_schema(input: &LogicalPlan) -> &DFSchema {
    match aggregation(input) {
        Some(aggregate) => aggregate.input.schema(),
        None => input.schema(),
    }
}

/// Whether `schema` has this very column. Outer references carry the qualifier
/// of the field they were resolved to, so a missing one is significant.
fn has_field(schema: &DFSchema, column: &Column) -> bool {
    schema.iter().any(|(qualifier, field)| {
        qualifier == column.relation.as_ref() && field.name() == &column.name
    })
}

/// Compute `aggregates` in the query whose SELECT list reads `input`.
///
/// `None` for window functions and set-returning functions: they run on the
/// aggregated rows, so the aggregation cannot be added on top of them.
fn add_aggregates(
    input: &LogicalPlan,
    aggregates: &[Expr],
) -> Result<Option<LogicalPlan>> {
    let (from, group_expr, mut aggr_expr) = match input {
        LogicalPlan::Window(_) | LogicalPlan::Unnest(_) => return Ok(None),
        // HAVING; a WHERE filter has no aggregation below it.
        LogicalPlan::Filter(having) if aggregation(input).is_some() => {
            let Some(aggregated) = add_aggregates(&having.input, aggregates)? else {
                return Ok(None);
            };
            return Filter::try_new(having.predicate.clone(), Arc::new(aggregated))
                .map(|having| Some(LogicalPlan::Filter(having)));
        }
        LogicalPlan::Aggregate(aggregate) => (
            Arc::clone(&aggregate.input),
            aggregate.group_expr.clone(),
            aggregate.aggr_expr.clone(),
        ),
        from => (Arc::new(from.clone()), vec![], vec![]),
    };
    for aggregate in aggregates {
        if !aggr_expr.contains(aggregate) {
            aggr_expr.push(aggregate.clone());
        }
    }
    Aggregate::try_new(from, group_expr, aggr_expr)
        .map(|aggregate| Some(LogicalPlan::Aggregate(aggregate)))
}

/// Whether `exprs` only read columns their new input still has. An aggregated
/// query hides the ungrouped columns of its FROM clause, also from subqueries.
fn columns_are_available(
    exprs: &[Expr],
    from: &DFSchema,
    input: &DFSchema,
) -> Result<bool> {
    for expr in exprs {
        if !expr
            .column_refs()
            .into_iter()
            .all(|column| input.is_column_from_schema(column))
        {
            return Ok(false);
        }
        let hidden = subquery_outer_columns(expr)?
            .iter()
            .any(|(_, column)| has_field(from, column) && !has_field(input, column));
        if hidden {
            return Ok(false);
        }
    }
    Ok(true)
}

fn subquery_of(expr: &Expr) -> Option<&Subquery> {
    match expr {
        Expr::ScalarSubquery(subquery)
        | Expr::Exists(Exists { subquery, .. })
        | Expr::InSubquery(InSubquery { subquery, .. })
        | Expr::SetComparison(SetComparison { subquery, .. }) => Some(subquery),
        _ => None,
    }
}

fn contains_subquery(expr: &Expr) -> Result<bool> {
    expr.exists(|expr| Ok(subquery_of(expr).is_some()))
}

/// The columns that the subqueries in `expr` read from outside themselves.
/// `Expr::contains_outer` and `LogicalPlan::all_out_ref_exprs` do not look into
/// nested subqueries.
fn subquery_outer_columns(expr: &Expr) -> Result<Vec<(FieldRef, Column)>> {
    let mut columns = Vec::new();
    expr.apply(|expr| {
        if let Some(subquery) = subquery_of(expr) {
            columns.append(&mut outer_columns(&subquery.subquery)?);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(columns)
}

/// The columns that the query `plan` reads from outside, at any depth. What a
/// nested subquery reads belongs to the nearest query that has the column.
fn outer_columns(plan: &LogicalPlan) -> Result<Vec<(FieldRef, Column)>> {
    let mut columns = Vec::new();
    let inputs = plan.inputs();
    plan.apply_expressions(|expr| {
        expr.apply(|expr| {
            if let Expr::OuterReferenceColumn(field, column) = expr {
                columns.push((Arc::clone(field), column.clone()));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let mut nested = subquery_outer_columns(expr)?;
        nested.retain(|(_, column)| {
            !inputs
                .iter()
                .any(|input| has_field(from_schema(input), column))
        });
        columns.append(&mut nested);
        Ok(TreeNodeRecursion::Continue)
    })?;
    for input in inputs {
        let mut below = outer_columns(input)?;
        if let LogicalPlan::Join(join) = plan
            && is_lateral(input)
        {
            below.retain(|(_, column)| !has_field(join.left.schema(), column));
        }
        columns.append(&mut below);
    }
    Ok(columns)
}

/// Whether `input` of a join is a LATERAL subquery that reads outer columns,
/// which can be those of the other side.
fn is_lateral(input: &LogicalPlan) -> bool {
    match input {
        LogicalPlan::SubqueryAlias(alias) => is_lateral(&alias.input),
        input => matches!(input, LogicalPlan::Subquery(_)),
    }
}

/// What a scalar subquery returns, in terms of the query around it.
struct Lifted {
    value: Expr,
    /// One `true` column with the subquery's rows; `None` if always one row.
    rows: Option<LogicalPlan>,
}

/// The query whose expressions are being rewritten.
struct EnclosingQuery<'a> {
    from: &'a DFSchema,
    /// Aggregates taken over from its subqueries.
    aggregates: Vec<Expr>,
    /// See [`rewrite_node`].
    left_behind: &'a [Expr],
}

impl EnclosingQuery<'_> {
    fn replace_subquery(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        if let Expr::ScalarSubquery(subquery) = &expr {
            let owned = self.aggregates.len();
            if let Some(lifted) = self.lift(&subquery.subquery)? {
                return Ok(Transformed::new(
                    self.lifted_value(lifted)?,
                    true,
                    TreeNodeRecursion::Jump,
                ));
            }
            self.aggregates.truncate(owned);
        }
        refresh_outer_references(expr)
    }

    fn lifted_value(&self, lifted: Lifted) -> Result<Expr> {
        let value = self.resolve(lifted.value)?;
        Ok(match lifted.rows {
            Some(rows) => case_when(scalar_subquery(rows)?, value, None),
            None => value,
        })
    }

    /// Turn outer references to this query into its own columns. References to
    /// queries further out stay outer references.
    fn resolve(&self, expr: Expr) -> Result<Expr> {
        expr.transform(|expr| {
            Ok(match expr {
                Expr::OuterReferenceColumn(_, column)
                    if has_field(self.from, &column) =>
                {
                    Transformed::yes(Expr::Column(column))
                }
                expr => Transformed::no(expr),
            })
        })
        .map(|resolved| resolved.data)
    }

    /// `None` if the subquery must stay as it is.
    fn lift(&mut self, subquery: &LogicalPlan) -> Result<Option<Lifted>> {
        match subquery {
            LogicalPlan::Limit(limit) => {
                let Some(Lifted { value, rows }) = self.lift(&limit.input)? else {
                    return Ok(None);
                };
                let input = Arc::new(rows.map_or_else(one_row, Ok)?);
                let rows = Some(LogicalPlan::Limit(Limit {
                    skip: limit.skip.clone(),
                    fetch: limit.fetch.clone(),
                    input,
                }));
                Ok(Some(Lifted { value, rows }))
            }
            // Every row has the same value, so the distinct `true`s count alike.
            LogicalPlan::Distinct(Distinct::All(input)) => {
                Ok(self.lift(input)?.map(|Lifted { value, rows }| Lifted {
                    value,
                    rows: rows
                        .map(|rows| LogicalPlan::Distinct(Distinct::All(Arc::new(rows)))),
                }))
            }
            LogicalPlan::Projection(projection) => self.lift_select(projection),
            _ => Ok(None),
        }
    }

    fn lift_select(&mut self, select: &Projection) -> Result<Option<Lifted>> {
        let [value] = select.expr.as_slice() else {
            return Ok(None);
        };
        let value = value.clone().unalias();
        // One evaluation cannot stand for one per row.
        if value.is_volatile() {
            return Ok(None);
        }
        let from = from_schema(&select.input);
        if subquery_outer_columns(&value)?
            .iter()
            .any(|(_, column)| has_field(from, column))
        {
            return Ok(None);
        }
        if let LogicalPlan::Aggregate(aggregate) = select.input.as_ref()
            && reads_outer(aggregate)
        {
            return self.lift_aggregates(value, aggregate);
        }
        if !self.left_behind.contains(&value) || value.any_column_refs() {
            return Ok(None);
        }
        Ok(Some(Lifted {
            value,
            rows: Some(rows_of(Arc::clone(&select.input))?),
        }))
    }

    /// Lift `value`, computed from `aggregate`, where at least one aggregate
    /// has an outer reference.
    fn lift_aggregates(
        &mut self,
        value: Expr,
        aggregate: &Aggregate,
    ) -> Result<Option<Lifted>> {
        let Some(functions) = aggregate
            .aggr_expr
            .iter()
            .map(classify)
            .collect::<Result<Option<Vec<_>>>>()?
        else {
            return Ok(None);
        };
        let all_outer = functions.iter().all(|(_, owner)| *owner == Owner::Outer);
        if !all_outer && !aggregate.group_expr.is_empty() {
            return Ok(None);
        }

        let columns = aggregate.schema.columns();
        let first = columns.len() - functions.len();
        let mut inner_reads = 0;
        let mut supported = true;
        let value = value
            .transform(|expr| {
                let Expr::Column(column) = &expr else {
                    return Ok(Transformed::no(expr));
                };
                let function = columns[first..]
                    .iter()
                    .position(|candidate| candidate == column)
                    .map(|index| &functions[index]);
                let replacement = match function {
                    Some((function, Owner::Outer)) => Some(self.take_over(function)?),
                    Some((function, Owner::Subquery)) => {
                        inner_reads += 1;
                        inner_aggregate(function, &aggregate.input)?
                    }
                    // A GROUP BY column of the subquery.
                    None => None,
                };
                Ok(match replacement {
                    Some(replacement) => Transformed::yes(replacement),
                    None => {
                        supported = false;
                        Transformed::no(expr)
                    }
                })
            })?
            .data;
        // Each inner aggregate reads the FROM clause again.
        if !supported || (inner_reads > 1 && !is_repeatable(&aggregate.input)?) {
            return Ok(None);
        }
        let rows = if !all_outer {
            None
        } else if aggregate.group_expr.is_empty() {
            // Without an aggregate of its own the subquery does not aggregate.
            Some(rows_of(Arc::clone(&aggregate.input))?)
        } else {
            let groups = Aggregate::try_new(
                Arc::clone(&aggregate.input),
                aggregate.group_expr.clone(),
                vec![],
            )?;
            Some(rows_of(Arc::new(LogicalPlan::Aggregate(groups)))?)
        };
        Ok(Some(Lifted { value, rows }))
    }

    /// Compute `function` in this query and return its result column. If its
    /// owner is further out, the next step up finds only outer references in it
    /// and moves it on.
    fn take_over(&mut self, function: &AggregateFunction) -> Result<Expr> {
        let aggregate = self.resolve(Expr::AggregateFunction(function.clone()))?;
        let column = Expr::Column(result_column(&aggregate));
        if !self.aggregates.contains(&aggregate) {
            self.aggregates.push(aggregate);
        }
        Ok(column)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owner {
    /// The query the aggregate is written in.
    Subquery,
    /// An enclosing query: the aggregate reads outer columns only.
    Outer,
}

/// The query level an aggregate belongs to. Like PostgreSQL, one that reads no
/// column at all belongs where it is written. `None` if it is not supported:
/// subqueries in an aggregate, and ordered-set aggregates over outer columns,
/// whose direct arguments do not count for the level.
fn classify(aggregate: &Expr) -> Result<Option<(AggregateFunction, Owner)>> {
    let aggregate = aggregate.clone().unalias();
    if contains_subquery(&aggregate)? {
        return Ok(None);
    }
    let outer = aggregate.contains_outer() && !aggregate.any_column_refs();
    let Expr::AggregateFunction(function) = aggregate else {
        return Ok(None);
    };
    if !outer {
        return Ok(Some((function, Owner::Subquery)));
    }
    if function.func.supports_within_group_clause() {
        return Ok(None);
    }
    Ok(Some((function, Owner::Outer)))
}

/// `function` over `input` as an expression of the enclosing query.
///
/// The conditions of an AND in its FILTER are placed by what they read:
/// - only outer columns: the same for every row of `input`, so they select
///   between the aggregate over `input` and over no rows;
/// - only `input`: they stay in the FILTER;
/// - both: they become a WHERE condition, which leaves the same rows for this
///   one aggregate and which DataFusion can decorrelate if it is an equality.
///
/// DataFusion computes the resulting subquery even for a condition that is never
/// true, and a moved condition for more rows than before. `None` if that could
/// raise an error which PostgreSQL does not, as in `sum(1 / x) FILTER (WHERE c)`.
fn inner_aggregate(
    function: &AggregateFunction,
    input: &Arc<LogicalPlan>,
) -> Result<Option<Expr>> {
    let original = function;
    let mut function = original.clone();
    let (mut outer, mut local, mut mixed) = (vec![], vec![], vec![]);
    if let Some(filter) = function.params.filter.take() {
        for condition in split_conjunction_owned(*filter) {
            if !condition.contains_outer() {
                local.push(condition);
            } else if condition.is_volatile() {
                return Ok(None);
            } else if condition.any_column_refs() {
                mixed.push(condition);
            } else {
                outer.push(condition);
            }
        }
    }
    let unfiltered = Expr::AggregateFunction(function.clone());
    if unfiltered.contains_outer() {
        return Ok(None);
    }
    // An EXISTS independent of the input rows gates the whole aggregate. Move
    // it next to the scalar subquery so that its correlation is one level deep.
    let mut from = Arc::clone(input);
    if let LogicalPlan::Filter(filter) = input.as_ref()
        && let Expr::Exists(exists) = &filter.predicate
    {
        let refs = outer_columns(&exists.subquery.subquery)?;
        if !refs.is_empty() && refs.iter().all(|(_, col)| !has_field(input.schema(), col))
        {
            if !is_repeatable(&exists.subquery.subquery)? {
                return Ok(None);
            }
            outer.push(filter.predicate.clone());
            from = Arc::clone(&filter.input);
        }
    }
    let is_guarded = !outer.is_empty() || !mixed.is_empty();
    if is_guarded && !operands_cannot_fail(original, input.schema())? {
        return Ok(None);
    }
    function.params.filter = conjunction(local).map(Box::new);
    if let Some(condition) = conjunction(mixed) {
        from = Arc::new(LogicalPlan::Filter(Filter::try_new(condition, from)?));
    }
    let result = scalar_aggregate(Expr::AggregateFunction(function), from)?;
    let Some(condition) = conjunction(outer) else {
        return Ok(Some(result));
    };
    let no_rows = LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: Arc::clone(input.schema()),
    });
    let empty_result = scalar_aggregate(unfiltered, Arc::new(no_rows))?;
    Ok(Some(case_when(condition, result, Some(empty_result))))
}

/// Whether evaluating the arguments, ORDER BY and FILTER of `function` cannot
/// raise an error for any row. Expressions not known to be safe count as unsafe.
fn operands_cannot_fail(function: &AggregateFunction, schema: &DFSchema) -> Result<bool> {
    let mut safe = true;
    Expr::AggregateFunction(function.clone()).apply_children(|operand| {
        operand.apply(|expr| {
            safe &= match expr {
                Expr::Column(_)
                | Expr::OuterReferenceColumn(..)
                | Expr::Literal(..)
                | Expr::Alias(_)
                | Expr::Not(_)
                | Expr::IsNull(_)
                | Expr::IsNotNull(_)
                | Expr::IsTrue(_)
                | Expr::IsNotTrue(_)
                | Expr::IsFalse(_)
                | Expr::IsNotFalse(_)
                | Expr::IsUnknown(_)
                | Expr::IsNotUnknown(_)
                | Expr::Between(_)
                | Expr::InList(_)
                | Expr::Case(_) => true,
                Expr::BinaryExpr(binary) => match binary.op {
                    Operator::And | Operator::Or => true,
                    // Integers, decimals and dates can overflow. PostgreSQL
                    // sessions have replaced the integer operators by checked
                    // functions before this rule, which are not safe either.
                    Operator::Plus | Operator::Minus | Operator::Multiply => {
                        expr.get_type(schema)?.is_floating()
                    }
                    Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom => true,
                    _ => false,
                },
                Expr::Cast(cast) => match cast.expr.as_ref() {
                    Expr::Literal(value, _) => {
                        value.cast_to(cast.field.data_type()).is_ok()
                    }
                    value => {
                        is_widening(&value.get_type(schema)?, cast.field.data_type())
                    }
                },
                _ => false,
            };
            Ok(if safe {
                TreeNodeRecursion::Continue
            } else {
                TreeNodeRecursion::Stop
            })
        })
    })?;
    Ok(safe)
}

/// Whether every value of `from` has one in `to`, as for the casts that type
/// coercion adds.
fn is_widening(from: &DataType, to: &DataType) -> bool {
    if from == to || from.is_null() || (from.is_string() && to.is_string()) {
        return true;
    }
    if from.is_integer() && to.is_integer() {
        let (from_width, to_width) = (from.primitive_width(), to.primitive_width());
        return if from.is_signed_integer() == to.is_signed_integer() {
            from_width <= to_width
        } else {
            to.is_signed_integer() && from_width < to_width
        };
    }
    (from.is_integer() && to.is_floating())
        || matches!((from, to), (DataType::Float32, DataType::Float64))
}

/// Whether reading `plan` twice gives the same rows twice.
fn is_repeatable(plan: &LogicalPlan) -> Result<bool> {
    let mut repeatable = true;
    plan.apply_with_subqueries(|node| {
        // Ties make the rows of these depend on the input order.
        repeatable &= !matches!(
            node,
            LogicalPlan::Limit(_)
                | LogicalPlan::Window(_)
                | LogicalPlan::Distinct(Distinct::On(_))
        );
        node.apply_expressions(|expr| {
            repeatable &= !expr.is_volatile();
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(if repeatable {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    })?;
    Ok(repeatable)
}

fn result_column(aggregate: &Expr) -> Column {
    Column::new_unqualified(aggregate.schema_name().to_string())
}

fn scalar_aggregate(aggregate: Expr, from: Arc<LogicalPlan>) -> Result<Expr> {
    let column = Expr::Column(result_column(&aggregate));
    let aggregated = Aggregate::try_new(from, vec![], vec![aggregate])?;
    let select =
        Projection::try_new(vec![column], Arc::new(LogicalPlan::Aggregate(aggregated)))?;
    scalar_subquery(LogicalPlan::Projection(select))
}

/// Keep the original field (including its type) and first occurrence order,
/// just like `all_out_ref_exprs`, but include references in nested subqueries.
fn outer_reference_exprs(plan: &LogicalPlan) -> Result<Vec<Expr>> {
    let mut refs = Vec::new();
    for (field, column) in outer_columns(plan)? {
        let expr = Expr::OuterReferenceColumn(field, column);
        if !refs.contains(&expr) {
            refs.push(expr);
        }
    }
    Ok(refs)
}

fn scalar_subquery(plan: LogicalPlan) -> Result<Expr> {
    Ok(Expr::ScalarSubquery(Subquery {
        outer_ref_columns: outer_reference_exprs(&plan)?,
        subquery: Arc::new(plan),
        spans: Spans::new(),
    }))
}

fn case_when(condition: Expr, value: Expr, otherwise: Option<Expr>) -> Expr {
    Expr::Case(Case::new(
        None,
        vec![(Box::new(condition), Box::new(value))],
        otherwise.map(Box::new),
    ))
}

/// `SELECT true FROM input`
fn rows_of(input: Arc<LogicalPlan>) -> Result<LogicalPlan> {
    Projection::try_new(vec![lit(true)], input).map(LogicalPlan::Projection)
}

/// `SELECT true`
fn one_row() -> Result<LogicalPlan> {
    rows_of(Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: true,
        schema: Arc::new(DFSchema::empty()),
    })))
}

/// Rewriting the plan of a subquery can remove its references to a query, which
/// its expression lists separately.
fn refresh_outer_references(mut expr: Expr) -> Result<Transformed<Expr>> {
    let subquery = match &mut expr {
        Expr::ScalarSubquery(subquery)
        | Expr::Exists(Exists { subquery, .. })
        | Expr::InSubquery(InSubquery { subquery, .. })
        | Expr::SetComparison(SetComparison { subquery, .. }) => subquery,
        _ => return Ok(Transformed::no(expr)),
    };
    let outer_ref_columns = outer_reference_exprs(&subquery.subquery)?;
    if subquery.outer_ref_columns == outer_ref_columns {
        return Ok(Transformed::no(expr));
    }
    subquery.outer_ref_columns = outer_ref_columns;
    Ok(Transformed::yes(expr))
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use datafusion::arrow::array::{ArrayRef, AsArray};
    use datafusion::arrow::datatypes::Int64Type;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;

    /// Planning over VALUES never waits for I/O.
    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = pin!(future);
        let mut context = Context::from_waker(Waker::noop());
        loop {
            if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
                return output;
            }
        }
    }

    /// The plan the rule sees, and what it returns.
    fn analyze(sql: &str) -> (LogicalPlan, LogicalPlan) {
        let state = SessionContext::new().state();
        let plan = block_on(state.create_logical_plan(sql)).expect(sql);
        let analyzed = OuterReferenceAggregates
            .analyze(plan.clone(), &ConfigOptions::default())
            .expect(sql);
        assert_eq!(
            plan.schema().field_names(),
            analyzed.schema().field_names(),
            "{sql}"
        );
        (plan, analyzed)
    }

    /// The rows of a query over BIGINT columns, sorted.
    fn execute(sql: &str) -> Vec<Vec<Option<i64>>> {
        // One partition needs no Tokio runtime.
        let config = SessionConfig::new().with_target_partitions(1);
        let context = SessionContext::new_with_config(config);
        context.add_analyzer_rule(Arc::new(OuterReferenceAggregates));
        let batches =
            block_on(async { context.sql(sql).await?.collect().await }).expect(sql);
        let mut rows = Vec::new();
        for batch in &batches {
            for row in 0..batch.num_rows() {
                let value = |column: &ArrayRef| {
                    column.as_primitive::<Int64Type>().iter().nth(row).flatten()
                };
                rows.push(batch.columns().iter().map(value).collect());
            }
        }
        rows.sort();
        rows
    }

    const OUTER: &str = "(VALUES (1, 2), (2, 0)) o(k, c)";
    const INNER: &str = "(VALUES (1, 10)) i(a, x)";

    /// The analyzed plan, which must not be correlated any more. (Output names
    /// keep the original expression.)
    fn shape(select: &str) -> String {
        let (_, analyzed) = analyze(&format!("SELECT {select} FROM {OUTER}"));
        analyzed
            .apply_with_subqueries(|node| {
                assert!(
                    node.expressions().iter().all(|expr| !expr.contains_outer()),
                    "{node}"
                );
                Ok(TreeNodeRecursion::Continue)
            })
            .expect(select);
        analyzed.display_indent().to_string()
    }

    #[test]
    fn aggregate_belongs_to_the_level_of_its_columns() {
        // Only outer columns: the outer query aggregates its own rows.
        let outer = shape(&format!(
            "(SELECT count(*) FILTER (WHERE c <> 0) FROM {INNER})"
        ));
        assert!(
            outer.contains("aggr=[[count(Int64(1)) FILTER (WHERE o.c != Int64(0))]]"),
            "{outer}"
        );

        // An inner argument: the subquery aggregates, under an outer condition.
        let inner = shape(&format!(
            "(SELECT count(x) FILTER (WHERE c <> 0 AND a = 1) FROM {INNER})"
        ));
        assert!(
            inner.contains("aggr=[[count(i.x) FILTER (WHERE i.a = Int64(1))]]"),
            "{inner}"
        );
        assert!(inner.contains("CASE WHEN o.c != Int64(0) THEN"), "{inner}");

        // Operands that cannot fail may be computed whatever the condition is.
        shape(&format!(
            "(SELECT sum(CASE WHEN x > 3 THEN CAST(x AS DOUBLE) + 1.5 ELSE -1 END) \
             FILTER (WHERE c <> 0 AND a IN (1, 2)) FROM {INNER})"
        ));
    }

    #[test]
    fn aggregate_moves_out_to_the_nearest_owner() {
        // `k` names a column of the middle and the outer query: the middle wins.
        let nearest = shape(&format!(
            "(SELECT (SELECT sum(o.k) FROM {INNER}) FROM (VALUES (5)) o(k))"
        ));
        assert_eq!(nearest.matches("aggr=[[sum(o.k)]]").count(), 1, "{nearest}");
        assert!(nearest.starts_with("Projection: (<subquery>)"), "{nearest}");

        // Two levels up.
        let far = shape(&format!(
            "(SELECT (SELECT sum(o.k) FROM {INNER}) FROM (VALUES (5)) m(b))"
        ));
        assert!(far.starts_with("Projection: CASE WHEN"), "{far}");
    }

    /// A condition on both the inner and the outer query puts the outer column
    /// into a subquery, which has to move out just the same.
    #[test]
    fn mixed_filter_moves_out_with_its_subquery() {
        let rows = |values: [i64; 2]| values.map(|value| vec![Some(value)]).to_vec();
        assert_eq!(
            execute(
                "SELECT (SELECT (SELECT count(x) FILTER (WHERE a = c) \
                 FROM (VALUES (1,10),(2,20)) i(a,x)) FROM (VALUES (1)) m(b)) \
                 FROM (VALUES (1,2),(2,0)) o(k,c)"
            ),
            rows([0, 1])
        );

        let two = "(VALUES (1, 10), (2, 20)) i(a, x)";
        let count = format!("(SELECT count(x) FILTER (WHERE a = c) FROM {two})");
        // Three levels, inside an expression, and with the rows of `m` deciding.
        for (value, expected) in [
            (
                format!("(SELECT (SELECT {count} FROM (VALUES (1)) m(b)) FROM {INNER})"),
                [Some(1), Some(0)],
            ),
            (
                format!("(SELECT {count} + 1 FROM (VALUES (1), (2)) m(b) LIMIT 1)"),
                [Some(2), Some(1)],
            ),
            (
                format!("(SELECT {count} FROM (VALUES (2)) m(b) WHERE b = k)"),
                [None, Some(0)],
            ),
        ] {
            assert_eq!(
                execute(&format!("SELECT k, {value} FROM {OUTER}")),
                [vec![Some(1), expected[0]], vec![Some(2), expected[1]]],
                "{value}"
            );
        }

        // The nearest query with that column owns it: `c` is 1 for every row.
        assert_eq!(
            execute(&format!(
                "SELECT (SELECT (SELECT count(x) FILTER (WHERE a = o.c) FROM {two}) \
                 FROM (VALUES (1)) o(c)) FROM {OUTER}"
            )),
            rows([1, 1])
        );
    }

    #[test]
    fn generated_and_refreshed_subqueries_keep_typed_outer_references() {
        let (plan, _) = analyze(&format!(
            "SELECT (SELECT count(x) FROM {INNER} WHERE a = o.c AND EXISTS \
             (SELECT 1 FROM (VALUES (1)) j(z) WHERE z = o.k AND i.a = o.c)) \
             FROM {OUTER}"
        ));
        let original = plan.expressions().remove(0).unalias();
        let input = subquery_of(&original).unwrap();
        let generated = scalar_subquery(input.subquery.as_ref().clone()).unwrap();
        let refreshed = refresh_outer_references(original).unwrap().data;
        for expr in [generated, refreshed] {
            let refs = &subquery_of(&expr).unwrap().outer_ref_columns;
            assert_eq!(refs.len(), 2);
            for (reference, name) in refs.iter().zip(["c", "k"]) {
                let Expr::OuterReferenceColumn(field, column) = reference else {
                    panic!("expected a typed outer reference, got {reference}");
                };
                assert_eq!(column, &Column::new(Some("o"), name));
                assert_eq!(field.data_type(), &DataType::Int64);
            }
        }
    }

    #[test]
    fn mixed_filter_with_nested_outer_reference() {
        let sql = "SELECT (SELECT count(x) FILTER (WHERE a = c) \
                   FROM (VALUES (1,10),(2,20)) i(a,x) \
                   WHERE EXISTS (SELECT 1 FROM (VALUES (1)) j(z) WHERE z = o.k)) \
                   FROM (VALUES (1,2),(2,0)) o(k,c)";
        assert_eq!(execute(sql), [vec![Some(0)], vec![Some(1)]]);

        // Both rows match the FILTER. Only the first passes EXISTS.
        let sql = "SELECT k, (SELECT count(x) FILTER (WHERE a = c) \
                   FROM (VALUES (1,10),(2,20)) i(a,x) \
                   WHERE EXISTS (SELECT 1 FROM (VALUES (1)) j(z) WHERE z = o.k)) \
                   FROM (VALUES (1,2),(2,2)) o(k,c)";
        assert_eq!(
            execute(sql),
            [vec![Some(1), Some(1)], vec![Some(2), Some(0)]]
        );
        assert_eq!(
            execute(&sql.replace("WHERE EXISTS", "WHERE NOT EXISTS")),
            [vec![Some(1), Some(0)], vec![Some(2), Some(1)]]
        );
    }

    /// References that stay within the subquery do not count as outer ones.
    #[test]
    fn references_inside_a_subquery_keep_their_scope() {
        let from = "(VALUES (1, 10), (2, 20)) i(a, x)";
        for source in [
            // `m` is the EXISTS subquery's own table, not the enclosing one.
            format!(
                "{from} WHERE EXISTS (SELECT 1 FROM (VALUES (1), (2)) m(b) WHERE b = i.a)"
            ),
            format!(
                "{from}, LATERAL (SELECT z FROM (VALUES (1), (2)) j(z) WHERE z = i.a) l"
            ),
        ] {
            let count = format!("(SELECT count(x) FILTER (WHERE a = c) FROM {source})");
            for value in [
                count.clone(),
                format!("(SELECT {count} FROM (VALUES (1)) m(b))"),
            ] {
                assert_eq!(
                    execute(&format!("SELECT k, {value} FROM {OUTER}")),
                    [vec![Some(1), Some(1)], vec![Some(2), Some(0)]],
                    "{value}"
                );
            }
        }

        // EXISTS does not evaluate a SELECT list that could not be moved out.
        let count = format!("(SELECT count(x) FILTER (WHERE a = c) FROM {from})");
        assert_eq!(
            execute(&format!(
                "SELECT k, {count} FROM {OUTER} \
                 WHERE EXISTS (SELECT {count} FROM (VALUES (1)) m(b))"
            )),
            [vec![Some(1), Some(1)], vec![Some(2), Some(0)]]
        );
    }

    #[test]
    fn plans_without_outer_reference_aggregates_are_unchanged() {
        for select in [
            format!("(SELECT count(*) FILTER (WHERE x > 1) FROM {INNER})"),
            format!("(SELECT count(x) FROM {INNER} WHERE a = k)"),
            format!("(SELECT DISTINCT c + random() FROM {INNER})"),
            format!("k IN (SELECT a FROM {INNER} WHERE x > c)"),
            "count(*) FILTER (WHERE c <> 0)".to_string(),
        ] {
            let (plan, analyzed) = analyze(&format!("SELECT {select} FROM {OUTER}"));
            assert_eq!(plan, analyzed, "{select}");
        }
    }

    /// An outer-reference aggregate elsewhere in the statement does not extend
    /// the rewrite to subqueries without one.
    #[test]
    fn unrelated_subqueries_are_unchanged() {
        for unrelated in [
            format!("(SELECT DISTINCT c + random() FROM {INNER})"),
            format!("(SELECT DISTINCT c FROM {INNER})"),
            format!("(SELECT c FROM {INNER} LIMIT 1)"),
            format!("(SELECT max(x) + c FROM {INNER} WHERE a = k)"),
        ] {
            let (plan, analyzed) = analyze(&format!(
                "SELECT {unrelated}, (SELECT count(x) FILTER (WHERE c <> 0) FROM {INNER}) \
                 FROM {OUTER}"
            ));
            let (before, after) = (plan.expressions(), analyzed.expressions());
            assert_eq!(before[0], after[0], "{unrelated}");
            assert_ne!(before[1], after[1], "{unrelated}");
        }
    }

    /// PostgreSQL refuses the first three; the others are not supported. All
    /// keep the plan that DataFusion reports as an error.
    #[test]
    fn invalid_and_unsupported_shapes_are_unchanged() {
        let outer_count = format!("(SELECT count(*) FILTER (WHERE c <> 0) FROM {INNER})");
        for sql in [
            format!("SELECT k, {outer_count} FROM {OUTER}"),
            format!("SELECT k FROM {OUTER} WHERE {outer_count} > 0"),
            format!(
                "SELECT k, (SELECT count(x) FILTER (WHERE c <> 0) FROM {INNER}) \
                 FROM {OUTER} GROUP BY k"
            ),
            // Evaluated per inner row, so not one condition per outer row.
            format!(
                "SELECT (SELECT count(x) FILTER (WHERE random() < c) FROM {INNER}) \
                 FROM {OUTER}"
            ),
            format!("SELECT (SELECT sum(x + c) FROM {INNER}) FROM {OUTER}"),
            // The condition may guard a division by zero.
            format!(
                "SELECT (SELECT sum(10 / x) FILTER (WHERE c <> 0) FROM {INNER}) \
                 FROM {OUTER}"
            ),
            format!(
                "SELECT (SELECT sum(x) FILTER (WHERE a = k AND 10 / a > 1) FROM {INNER}) \
                 FROM {OUTER}"
            ),
            format!(
                "SELECT (SELECT count(x) FILTER (WHERE 10 / c > 1) FROM {INNER}) \
                 FROM {OUTER}"
            ),
            // The condition may guard an integer overflow.
            format!(
                "SELECT (SELECT sum(x + 1) FILTER (WHERE c <> 0) FROM {INNER}) \
                 FROM {OUTER}"
            ),
            format!(
                "SELECT (SELECT count(x) FILTER (WHERE a = k AND x * 2 > 1) \
                 FROM {INNER}) FROM {OUTER}"
            ),
            // The nested predicate needs both levels and cannot become an outer guard.
            format!(
                "SELECT (SELECT count(x) FILTER (WHERE a = c) FROM {INNER} \
                 WHERE EXISTS (SELECT 1 FROM (VALUES (1)) j(z) WHERE z = o.k AND z = i.a)) \
                 FROM {OUTER}"
            ),
            // The inner result depends on two queries, so neither can take it over.
            format!(
                "SELECT (SELECT (SELECT count(x) FILTER (WHERE a = c AND x > b) \
                 FROM {INNER}) FROM (VALUES (1)) m(b)) FROM {OUTER}"
            ),
            format!(
                "SELECT (SELECT (SELECT count(x) FILTER (WHERE a = c) FROM {INNER}) + b \
                 FROM (VALUES (1)) m(b)) FROM {OUTER}"
            ),
            format!(
                "SELECT (SELECT count(*) FROM (VALUES (1)) m(b) \
                 WHERE (SELECT count(x) FILTER (WHERE a = c) FROM {INNER}) > 0) \
                 FROM {OUTER}"
            ),
            // The two aggregates could read different rows.
            format!(
                "SELECT (SELECT count(x) FILTER (WHERE c <> 0) + count(a) \
                 FROM (SELECT * FROM {INNER} LIMIT 1) i) FROM {OUTER}"
            ),
        ] {
            let (plan, analyzed) = analyze(&sql);
            assert_eq!(plan, analyzed, "{sql}");
        }
    }
}
