use crate::error::Result;
use crate::runtime::{
    BoolAggKind, CompareOp, ComputedAggArg, ComputedAggResult, DistinctAggKind,
    FanOutFieldSpec, GroupingColumn, HavingLookupSpec, IVM_AGG_VALUE_COLUMN,
    IVM_AVG_COLUMN, IVM_COUNT_COLUMN, IVM_HAVING_LOOKUP_COLUMN, IVM_MEDIAN_COLUMN,
    IVM_NONNULL_COUNT_COLUMN, IVM_RIGHT_AGG_COLUMN, IVM_SUM_COLUMN, IVM_VALUE_COLUMN,
    JoinKeyExprs, JoinOutputColumn, JoinSide, LeftAggregateOutput, LookupChainColumn,
    LookupChainSource, LookupChainStep, MinMaxKind, MultiAggSpec, MultiJoinColumn,
    MultiJoinCondition, MultiJoinKey, MultiJoinSource, RowScalarAggregateSpec,
    RowScalarComparison, RowScalarSpec, RowScalarValueSpec, ScalarTableSpec,
    SemiAntiCondition, UnionSourceSpec, VarianceKind, ViewSpec, WindowColumn,
    WindowFunction, WindowGroupSpec, approx_distinct_output_column,
    approx_percentile_output_column, bool_agg_output_column, encode_data_type,
    join_condition_column_name, join_key_expression_name, join_side_alias,
    string_agg_output_column, union_output_schema_for, wide_pair_alias,
};
use crate::table::IvmTable;
use arrow_schema::{DataType, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Column, DFSchema, ExprSchema, NullEquality, ScalarValue, TableReference,
};
use datafusion::logical_expr::expr::{AggregateFunction, GroupingSet, NullTreatment};
use datafusion::logical_expr::expr::{Alias, SetQuantifier};
use datafusion::logical_expr::expr::{BinaryExpr, Exists, InSubquery, SetComparison};
use datafusion::logical_expr::utils::{merge_schema, split_conjunction};
use datafusion::logical_expr::{
    Aggregate, Case, Distinct, Expr, Filter, Join, JoinType, LogicalPlan,
    LogicalPlanBuilder, Operator, Projection, Sort, SortExpr, Subquery, Union, Window,
    WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition,
};
use datafusion::prelude::SessionContext;
use datafusion::sql::unparser::Unparser;
use rootcause::report;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

mod aggregates;
mod fanout;
mod joins;
mod multi_join;
mod rows;
mod set_ops;
mod unions;
mod windows;

use self::aggregates::*;
use self::fanout::*;
use self::joins::*;
pub(crate) use self::joins::{
    bind_compact_pair_filter, check_wide_output_names, uniquify_wide_output_names,
};
use self::multi_join::*;
use self::rows::*;
pub(crate) use self::set_ops::restore_set_operation_joins;
use self::set_ops::*;
pub(crate) use self::unions::union_key_output_name;
use self::unions::*;
use self::windows::*;

#[cfg(test)]
pub(crate) mod test_helpers;
/// The inputs the executor knows before analyzing a statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalyzeRequest {
    /// The id the view is registered under (the target MV table).
    pub view_id: String,
    /// The materialized view table id (must already exist).
    pub mv_table_id: String,
    /// The value-count state table to use for MIN/MAX and DISTINCT views.
    ///
    /// The executor creates it (and replaces it on a definition change), so it
    /// is only known after the shape is known.
    pub state_table_id: Option<String>,
    /// Whether the statement is an internal derived step.  A derived step
    /// widens a union branch with the primary keys the maintenance needs when
    /// the consuming operator does not select them; a user statement keeps
    /// them an explicit part of the output contract.
    pub derived: bool,
    /// The external (foreign/external-file) sources the statement reads,
    /// keyed by their synthetic table id.  An external source can only be the
    /// right side of a `LEFT JOIN`; every other use is rejected.
    pub external_sources: HashMap<String, crate::external::ExternalSourceSpec>,
    /// The columns of a derived step's output that its consumers reference,
    /// as `(qualifier, name)`.  `None` means the statement is the outermost
    /// plan, so every materialized join column is an explicit output.
    pub referenced_columns: Option<HashSet<(Option<String>, String)>>,
}
impl AnalyzeRequest {
    fn state_table(&self) -> Result<String> {
        self.state_table_id.clone().ok_or_else(|| {
            rootcause::report!(
                "this view shape needs a value-count state table; the executor must create one and pass state_table_id"
            )
        })
    }
}
/// The analyzed definition of one `INSERT INTO ... SELECT` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzedView {
    /// The derived view definition, ready for `refresh_spec`.
    pub spec: ViewSpec,
    /// Stable hash of the definition; a different hash means the view must be
    /// rebuilt (old state tables dropped).
    pub definition_hash: String,
}
/// Analyze the SELECT plan of an `INSERT INTO <mv> SELECT ...` statement.
///
/// `tables` resolves the source tables referenced by the plan; keys may be
/// qualified (`schema.table`, `catalog.schema.table`) or bare table names.
pub fn analyze_select(
    plan: &LogicalPlan,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<AnalyzedView> {
    // `x = ANY (S)` is `x IN (S)` and `x <> ALL (S)` is `x NOT IN (S)` by the
    // SQL standard; normalizing them before planning makes DataFusion plan the
    // semi/anti joins the analyzer models instead of mark joins.
    let plan = normalize_quantified_comparisons(plan)?;
    // `INTERSECT ALL` / `EXCEPT ALL` expand their copies with an `Unnest`;
    // they are analyzed as the semi/anti join they are maintained from.
    // Callers restore before optimizing; this covers an optimized plan
    // whose counted form survived intact.
    let plan = restore_set_operation_joins(&plan)?;
    // A user `UNNEST` is refused outright, even next to a set operation that
    // alone would fall back — except the fan-out shape (one unnest of a list
    // column or scalar-UDF call over one keyed source), which the analyzer
    // maintains as its own view kind.
    if plan_contains_unnest(&plan) {
        return match try_analyze_fanout(&plan, tables, request) {
            Some(Ok(spec)) => Ok(AnalyzedView {
                definition_hash: definition_hash(&spec)?,
                spec,
            }),
            Some(Err(error)) => Err(error),
            None => Err(unnest_unsupported()),
        };
    }
    if contains_set_operation_unnest(&plan) {
        // The optimizer reshaped the counted form (an empty side drops the
        // join): not maintained, but not the user's `UNNEST` either, so a
        // fallback target may still recompute it.
        return Err(unsupported(
            "INTERSECT ALL/EXCEPT ALL whose counted plan the optimizer \
             reshaped (restore set operations before optimizing)",
        ));
    }
    // The optimizer keeps a projection over a projection around a pruned
    // subquery select list (a filtered window subquery, say); every shape
    // below reads one projection.
    if let Some(collapsed) = collapse_projections(&plan) {
        return analyze_select(&collapsed, tables, request);
    }
    let plan = &plan;
    // Incremental views need keyed sources: the refresh folds the changelog
    // through merge-on-read and retracts by key.  Append-only sources (with or
    // without a change column) are rejected explicitly.  An external source
    // has no changelog at all; it may only be a `LEFT JOIN` right side, which
    // the join analyzers enforce, so the keyed contract does not apply.
    for table in tables.values() {
        if request.external_sources.contains_key(&table.table_id) {
            continue;
        }
        if table.primary_keys.is_empty() {
            return Err(unsupported(format!(
                "source table {} has no primary key: incremental views need \
                 keyed sources (append-only sources are not supported)",
                table.table_name
            )));
        }
    }
    if matches!(plan, LogicalPlan::SubqueryAlias(_)) {
        return analyze_select(peel(plan), tables, request);
    }
    let spec = match plan {
        LogicalPlan::Projection(projection) => match peel(&projection.input) {
            LogicalPlan::Aggregate(aggregate) => {
                // Computed columns above the aggregate (a `GROUPING()` column
                // or an expression over the aggregate outputs) are materialized
                // by the aggregate analyzers.
                analyze_aggregate(aggregate, Some(projection), &[], tables, request)?
            }
            LogicalPlan::Limit(limit) => {
                // `ORDER BY ... LIMIT n OFFSET m` keeps a Limit (skip, fetch)
                // above the Sort's fetch.
                let offset = limit_bound(&limit.skip, "OFFSET")?.unwrap_or(0);
                let Some(fetch) = limit_bound(&limit.fetch, "LIMIT")? else {
                    return Err(unsupported(
                        "LIMIT without ORDER BY is not maintained (order the rows \
                         with ORDER BY ... LIMIT k)",
                    ));
                };
                // The optimizer may or may not push the fetch into the Sort,
                // so any Sort input is a top-k here.
                match peel(&limit.input) {
                    LogicalPlan::Sort(sort) => analyze_order_by_limit(
                        Some(projection),
                        sort,
                        tables,
                        request,
                        offset,
                        Some(fetch),
                    )?,
                    _ => {
                        return Err(unsupported(
                            "LIMIT without ORDER BY is not maintained (order \
                             the rows with ORDER BY ... LIMIT k)",
                        ));
                    }
                }
            }
            LogicalPlan::Sort(sort) => {
                // `DISTINCT ON (...) ... ORDER BY` keeps the final ordering in
                // a Sort above the aggregate; the ordering is not
                // materialized, but the `FIRST_VALUE` aggregates under it
                // define the picked rows.  A `fetch` is a `LIMIT`: a global
                // top-k.
                if sort.fetch.is_some() {
                    analyze_order_by_limit(
                        Some(projection),
                        sort,
                        tables,
                        request,
                        0,
                        None,
                    )?
                } else if let LogicalPlan::Aggregate(aggregate) = peel(&sort.input)
                    && aggregate.aggr_expr.iter().any(is_first_value_aggregate)
                {
                    analyze_aggregate(aggregate, Some(projection), &[], tables, request)?
                } else {
                    return Err(unsupported("projection over a sort"));
                }
            }
            LogicalPlan::Window(window) => {
                analyze_window(Some(projection), window, tables, request)?
            }
            LogicalPlan::Join(join) => {
                analyze_join(join, Some(projection), tables, request)?
            }
            LogicalPlan::Union(union) => {
                analyze_union(union, Some(projection), tables, request)?
            }
            LogicalPlan::Filter(filter) => {
                // `HAVING` is one or more filters directly above the
                // aggregate; a filter on a window rank column is top-k; a
                // guarded COUNT comparison is a correlated scalar subquery.
                if let Some(spec) =
                    try_analyze_guarded_count(Some(projection), filter, tables, request)?
                {
                    spec
                } else if let Some((aggregate, having, _)) =
                    having_aggregate(&projection.input)
                {
                    analyze_aggregate(
                        aggregate,
                        Some(projection),
                        &having,
                        tables,
                        request,
                    )?
                } else {
                    match try_analyze_top_k(Some(projection), filter, tables, request)? {
                        Some(spec) => spec,
                        None => analyze_row(plan, tables, request)?,
                    }
                }
            }
            LogicalPlan::TableScan(_) => analyze_row(plan, tables, request)?,
            LogicalPlan::Unnest(_) => return Err(unnest_unsupported()),
            other => {
                return Err(unsupported(format!(
                    "projection over {}",
                    plan_label(other)
                )));
            }
        },
        LogicalPlan::Filter(filter) => {
            // The projection above an aggregate may be optimized away (e.g.
            // for MIN/MAX), leaving a bare `Filter -> Aggregate` plan.
            if let Some(spec) = try_analyze_guarded_count(None, filter, tables, request)?
            {
                spec
            } else if let Some((aggregate, having, intermediate)) = having_aggregate(plan)
            {
                analyze_aggregate(aggregate, intermediate, &having, tables, request)?
            } else {
                analyze_row(plan, tables, request)?
            }
        }
        LogicalPlan::TableScan(_) => analyze_row(plan, tables, request)?,
        LogicalPlan::Sort(sort) => {
            analyze_order_by_limit(None, sort, tables, request, 0, None)?
        }
        LogicalPlan::Window(window) => analyze_window(None, window, tables, request)?,
        LogicalPlan::Limit(limit) => {
            let offset = limit_bound(&limit.skip, "OFFSET")?.unwrap_or(0);
            let Some(fetch) = limit_bound(&limit.fetch, "LIMIT")? else {
                return Err(unsupported(
                    "LIMIT without ORDER BY is not maintained (order the rows \
                     with ORDER BY ... LIMIT k)",
                ));
            };
            match peel(&limit.input) {
                LogicalPlan::Sort(sort) => analyze_order_by_limit(
                    None,
                    sort,
                    tables,
                    request,
                    offset,
                    Some(fetch),
                )?,
                _ => {
                    return Err(unsupported(
                        "LIMIT without ORDER BY is not maintained (order the rows \
                         with ORDER BY ... LIMIT k)",
                    ));
                }
            }
        }
        LogicalPlan::Aggregate(aggregate) => {
            analyze_aggregate(aggregate, None, &[], tables, request)?
        }
        LogicalPlan::Join(join) => analyze_join(join, None, tables, request)?,
        LogicalPlan::Union(union) => analyze_union(union, None, tables, request)?,
        LogicalPlan::Distinct(distinct) => {
            analyze_distinct_rows(distinct, tables, request)?
        }
        LogicalPlan::Unnest(_) => return Err(unnest_unsupported()),
        other => {
            return Err(unsupported(plan_label(other)));
        }
    };
    Ok(AnalyzedView {
        definition_hash: definition_hash(&spec)?,
        spec,
    })
}
/// The aggregate under one or more filters (a `HAVING` clause) together with
/// the predicates, when the plan has that shape.
fn having_aggregate(
    plan: &LogicalPlan,
) -> Option<(&Aggregate, Vec<Expr>, Option<&Projection>)> {
    let mut node = peel(plan);
    let mut conjuncts = Vec::new();
    while let LogicalPlan::Filter(filter) = node {
        conjuncts.extend(split_conjunction(&filter.predicate).into_iter().cloned());
        node = peel(&filter.input);
    }
    // The optimizer may keep a projection between the filter and the
    // aggregate (renaming or reordering the materialized columns); it is
    // the projection `analyze_aggregate` should name outputs by when
    // there is no projection above the filter.
    let mut intermediate = None;
    if let LogicalPlan::Projection(projection) = node
        && matches!(peel(&projection.input), LogicalPlan::Aggregate(_))
    {
        intermediate = Some(projection);
        node = peel(&projection.input);
    }
    match node {
        LogicalPlan::Aggregate(aggregate) if !conjuncts.is_empty() => {
            Some((aggregate, conjuncts, intermediate))
        }
        _ => None,
    }
}
type RowParts = (IvmTable, Option<Vec<String>>, Vec<String>, Option<String>);
/// The predicates DataFusion pushed into a table scan.
fn scan_filter(filters: &[Expr]) -> Result<Option<String>> {
    let mut filter: Option<String> = None;
    for predicate in filters {
        filter = Some(combine_filter(filter, render_filter(predicate)?));
    }
    Ok(filter)
}
/// The source and the filter of the plan below an aggregate, window or top-k
/// node.  The optimizer may push the projection (and, with a capable
/// provider, the filter) into the table scan, so plain projections and
/// filters are both collected.
fn collect_filtered_source(
    plan: &LogicalPlan,
    tables: &HashMap<String, IvmTable>,
    shape: &str,
) -> Result<(IvmTable, Option<String>)> {
    match peel(plan) {
        LogicalPlan::Projection(projection) => {
            // The optimizer hoists a variance argument or a shared aggregate
            // FILTER predicate into a projection (`CAST(value AS Float64) AS
            // __common_expr_1`, `value > 5 AS __common_expr_2`), so scalar
            // projections are allowed next to plain ones.
            if !is_plain_projection(projection) && !is_scalar_projection(projection) {
                // A computed projection over a compound source is a normal
                // derived step: materialize it and read the step as the
                // operator's source.
                if derived_sourceable(&projection.input) {
                    return Err(derived_source_error(shape, plan));
                }
                return Err(unsupported(format!(
                    "computed columns below {shape} are not supported"
                )));
            }
            collect_filtered_source(&projection.input, tables, shape)
        }
        LogicalPlan::Filter(filter) => {
            let (source, previous) =
                collect_filtered_source(&filter.input, tables, shape)?;
            let filter =
                Some(combine_filter(previous, render_filter(&filter.predicate)?));
            Ok((source, filter))
        }
        LogicalPlan::TableScan(scan) => {
            let source = resolve_table(tables, &scan.table_name)?.clone();
            Ok((source, scan_filter(&scan.filters)?))
        }
        // A plain `ORDER BY` (without a limit) does not change the multiset a
        // source contributes, so an operator below it reads through.
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => {
            collect_filtered_source(&sort.input, tables, shape)
        }
        LogicalPlan::Unnest(_) => Err(unnest_unsupported()),
        other if derived_sourceable(other) => Err(derived_source_error(shape, other)),
        other => Err(unsupported(format!("{shape} over {}", plan_label(other)))),
    }
}

/// The attachment the analyzer leaves on a compound source that must be
/// materialized as a derived view: the executor catches it, materializes the
/// subplan and retries the analysis against the derived MV.
#[derive(Debug)]
pub(crate) struct DerivedSource {
    /// The subplan to materialize.
    pub(crate) plan: LogicalPlan,
}

impl std::fmt::Display for DerivedSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a derived source")
    }
}

/// The attachment every unsupported-shape rejection carries, so the executor
/// can tell a shape the analyzer does not maintain (which may fall back to a
/// full recompute, Tier-2) from a plain error (a broken statement, a schema
/// mismatch) that must stay fatal.
#[derive(Debug)]
pub(crate) struct UnsupportedShape;

impl std::fmt::Display for UnsupportedShape {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an unsupported view shape")
    }
}

/// Whether a compound source can be materialized as a derived view.  The
/// executor materializes the subplan exactly like a registered view (its
/// spec, MV table and refresh are the normal ones), so any shape the
/// analyzer itself maintains qualifies.
pub(crate) fn derived_sourceable(plan: &LogicalPlan) -> bool {
    match peel(plan) {
        // A plain projection (or a bare table alias) stays inline; a computed
        // projection is a row step.
        LogicalPlan::Projection(projection) => match peel(&projection.input) {
            // A plain projection over a table scan/filter stays inline; a
            // computed one is a row step.
            LogicalPlan::TableScan(_) | LogicalPlan::Filter(_) => {
                !is_plain_projection(projection) && source_beneath(&projection.input)
            }
            // A plain projection over an aggregate/join/window is the
            // materializable output of that compound source.
            _ => derived_sourceable(&projection.input),
        },
        LogicalPlan::Filter(filter) => source_beneath(&filter.input),
        LogicalPlan::Join(_)
        | LogicalPlan::Aggregate(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Union(_)
        | LogicalPlan::Distinct(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_) => true,
        _ => false,
    }
}

/// Whether a computed projection's input is a table, filter or compound
/// source it can be materialized over.
fn source_beneath(plan: &LogicalPlan) -> bool {
    match peel(plan) {
        LogicalPlan::Projection(projection) => match peel(&projection.input) {
            LogicalPlan::TableScan(_) | LogicalPlan::Filter(_) => {
                !is_plain_projection(projection) && source_beneath(&projection.input)
            }
            _ => source_beneath(&projection.input),
        },
        LogicalPlan::Filter(filter) => source_beneath(&filter.input),
        LogicalPlan::TableScan(_)
        | LogicalPlan::Join(_)
        | LogicalPlan::Aggregate(_)
        | LogicalPlan::Window(_)
        | LogicalPlan::Union(_)
        | LogicalPlan::Distinct(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_) => true,
        _ => false,
    }
}

/// The error asking the executor to materialize `plan` as a derived view.
pub(crate) fn derived_source_error(shape: &str, plan: &LogicalPlan) -> rootcause::Report {
    report!(
        "{shape} reads {}: it is materialized as a derived view",
        plan_label(plan)
    )
    .attach(DerivedSource { plan: plan.clone() })
}
/// `(previous) AND (rendered)` when a filter was already collected.
fn combine_filter(previous: Option<String>, rendered: String) -> String {
    match previous {
        Some(previous) => format!("({previous}) AND ({rendered})"),
        None => rendered,
    }
}
/// An aggregate `FILTER (WHERE ...)` predicate is evaluated against the source
/// rows the view reads, so it may only refer to source columns.
fn validate_filter_columns(source: &IvmTable, filter: &Expr) -> Result<()> {
    let stripped = strip_relations(filter.clone())?;
    stripped
        .apply(|node| {
            if let Expr::Column(column) = node
                && source.schema.field_with_name(&column.name).is_err()
            {
                return Err(datafusion::error::DataFusionError::Plan(format!(
                    "FILTER over {} does not refer to a source column",
                    column.name
                )));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(|error| unsupported(format!("FILTER {error}")))?;
    Ok(())
}
/// Validate a filter and render it to canonical SQL over unqualified columns,
/// so it can be embedded in the runtime's queries under any table alias.
fn render_filter(expr: &Expr) -> Result<String> {
    validate_filter(expr)?;
    let stripped = strip_relations(expr.clone())?;
    let ast = Unparser::default()
        .expr_to_sql(&stripped)
        .map_err(|error| unsupported(format!("filter {error}")))?;
    Ok(ast.to_string())
}
/// Render an expression to SQL over unqualified columns, for the runtime to
/// parse back (aggregate calls and join predicates included).
/// Rewrite the quantified comparisons into the maintained semi/anti shapes.
///
/// `x = ANY (S)` is exactly `x IN (S)` and `x <> ALL (S)` is exactly
/// `x NOT IN (S)`, so those keep the cheaper `IN` forms.  The remaining
/// quantifiers are rewritten into `EXISTS` predicates whose filter sees the
/// comparison truth: `x op ANY (S)` keeps a left row exactly when some right
/// row satisfies `x op y`, and `x op ALL (S)` exactly when no right row makes
/// `x op y` false or unknown.  A `NOT` directly above a quantifier is pushed
/// into it with the complementary operator (`NOT (x op ANY S)` is
/// `x complement(op) ALL S`), so a quantifier below a wider `NOT` keeps its
/// mark-join plan and is rejected by the analyzer rather than mistranslated.
pub(crate) fn normalize_quantified_comparisons(
    plan: &LogicalPlan,
) -> Result<LogicalPlan> {
    plan.clone()
        .transform_down(|node| {
            // The expressions of a node resolve against its inputs.
            let schema = merge_schema(&node.inputs());
            node.map_expressions(|expr| {
                expr.transform_down(|expr| {
                    rewrite_set_comparison(expr, &schema).map_err(|error| {
                        datafusion::error::DataFusionError::Plan(error.to_string())
                    })
                })
            })
        })
        .map(|transformed| transformed.data)
        .map_err(|error| {
            unsupported(format!("normalize quantified comparisons: {error}"))
        })
}

/// The complementary operator: `NOT (x op y)` is `x complement(op) y`.
fn complement_operator(op: Operator) -> Result<Operator> {
    Ok(match op {
        Operator::Eq => Operator::NotEq,
        Operator::NotEq => Operator::Eq,
        Operator::Lt => Operator::GtEq,
        Operator::LtEq => Operator::Gt,
        Operator::Gt => Operator::LtEq,
        Operator::GtEq => Operator::Lt,
        other => {
            return Err(unsupported(format!("quantified comparison {other}")));
        }
    })
}

fn rewrite_set_comparison(
    expr: Expr,
    outer_schema: &DFSchema,
) -> Result<Transformed<Expr>> {
    match expr {
        Expr::Not(inner) if matches!(inner.as_ref(), Expr::SetComparison(_)) => {
            let Expr::SetComparison(comparison) = *inner else {
                unreachable!("the guard checked the variant");
            };
            let comparison = SetComparison {
                quantifier: match comparison.quantifier {
                    SetQuantifier::Any => SetQuantifier::All,
                    SetQuantifier::All => SetQuantifier::Any,
                },
                op: complement_operator(comparison.op)?,
                ..comparison
            };
            Ok(Transformed::yes(build_set_comparison(
                comparison,
                outer_schema,
            )?))
        }
        Expr::SetComparison(comparison) => Ok(Transformed::yes(build_set_comparison(
            comparison,
            outer_schema,
        )?)),
        other => Ok(Transformed::no(other)),
    }
}

fn build_set_comparison(
    comparison: SetComparison,
    outer_schema: &DFSchema,
) -> Result<Expr> {
    let SetComparison {
        expr,
        subquery,
        op,
        quantifier,
    } = comparison;
    match (quantifier, op) {
        (SetQuantifier::Any, Operator::Eq) => {
            return Ok(Expr::InSubquery(InSubquery::new(expr, subquery, false)));
        }
        (SetQuantifier::All, Operator::NotEq) => {
            return Ok(Expr::InSubquery(InSubquery::new(expr, subquery, true)));
        }
        _ => {}
    }
    let left = to_outer_reference(*expr, outer_schema)?;
    let subquery_schema = subquery.subquery.schema();
    if subquery_schema.fields().is_empty() {
        return Err(unsupported(
            "a quantified comparison needs a single subquery column",
        ));
    }
    let right = Expr::Column(Column::from(subquery_schema.qualified_field(0)));
    let comparison =
        Expr::BinaryExpr(BinaryExpr::new(Box::new(left), op, Box::new(right)));
    // The EXISTS filter holds where the comparison is true (`ANY`) or where
    // no row makes it false or unknown (`ALL`, as an anti join).
    let (filter, negated) = match quantifier {
        SetQuantifier::Any => (comparison, false),
        SetQuantifier::All => (Expr::IsNotTrue(Box::new(comparison)), true),
    };
    let plan = LogicalPlanBuilder::from(subquery.subquery.as_ref().clone())
        .filter(filter)?
        .build()?;
    let outer_ref_columns = plan.all_out_ref_exprs();
    Ok(Expr::Exists(Exists {
        subquery: Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns,
            spans: subquery.spans,
        },
        negated,
    }))
}

/// Mark every outer column of a quantified comparison's left expression, so
/// the subquery can reference it (the same form DataFusion's own
/// `RewriteSetComparison` rule builds).
fn to_outer_reference(expr: Expr, outer_schema: &DFSchema) -> Result<Expr> {
    expr.transform_up(|expr| match expr {
        Expr::Column(column) => {
            let field = outer_schema.field_from_column(&column).map_err(|error| {
                datafusion::error::DataFusionError::Plan(format!(
                    "quantified comparison {error}"
                ))
            })?;
            Ok(Transformed::yes(Expr::OuterReferenceColumn(
                Arc::clone(field),
                column,
            )))
        }
        Expr::OuterReferenceColumn(_, _) => Ok(Transformed::no(expr)),
        other => Ok(Transformed::no(other)),
    })
    .map(|transformed| transformed.data)
    .map_err(|error| unsupported(format!("quantified comparison {error}")))
}

fn render_expression(expr: &Expr) -> Result<String> {
    let stripped = strip_relations(expr.clone())?;
    let ast = Unparser::default()
        .expr_to_sql(&stripped)
        .map_err(|error| unsupported(format!("expression {error}")))?;
    Ok(ast.to_string())
}
fn strip_relations(expr: Expr) -> Result<Expr> {
    expr.transform_down(|node| match node {
        Expr::Column(column) if column.relation.is_some() => Ok(Transformed::yes(
            Expr::Column(Column::from_name(column.name.clone())),
        )),
        other => Ok(Transformed::no(other)),
    })
    .map(|transformed| transformed.data)
    .map_err(|error| unsupported(format!("filter {error}")))
}
fn validate_filter(expr: &Expr) -> Result<()> {
    expr.apply(|node| {
        match node {
            Expr::ScalarSubquery(_) => {
                return Err(datafusion::error::DataFusionError::Plan(
                    "a filter may not contain a subquery; a HAVING subquery \
                     needs two views: group the source in one view, then \
                     filter it against the subquery in a second view"
                        .to_string(),
                ));
            }
            Expr::AggregateFunction(_)
            | Expr::WindowFunction(_)
            | Expr::Exists { .. }
            | Expr::InSubquery(_) => {
                return Err(datafusion::error::DataFusionError::Plan(
                    "filters may not contain aggregates, windows or subqueries"
                        .to_string(),
                ));
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(|error| unsupported(format!("filter {error}")))?;
    Ok(())
}
/// Render the `ORDER BY` items of a window or aggregate expression.
fn render_order_items(order_by: &[SortExpr]) -> Result<Vec<String>> {
    order_by
        .iter()
        .map(|sort| match column_name(&sort.expr) {
            Some(column) => Ok(render_order_key(&column, sort.asc, sort.nulls_first)),
            None => render_order_expr(&sort.expr, sort.asc, sort.nulls_first),
        })
        .collect()
}
/// Render a string literal argument (`','`).
fn render_string_literal(expr: &Expr) -> Option<String> {
    let value = match expr {
        Expr::Literal(ScalarValue::Utf8(Some(value)), _) => value.as_str(),
        Expr::Literal(ScalarValue::LargeUtf8(Some(value)), _) => value.as_str(),
        Expr::Literal(ScalarValue::Utf8View(Some(value)), _) => value.as_str(),
        _ => return None,
    };
    Some(format!("'{}'", value.replace('\'', "''")))
}
/// The alias the projection gives a window expression, when it has one (the
/// outermost alias wins).
fn projection_alias(projection: &Projection, target: &Expr) -> Option<String> {
    let target_display = format!("{target}");
    for expr in &projection.expr {
        let mut name = None;
        let mut inner = expr;
        while let Expr::Alias(alias) = inner {
            if name.is_none() {
                name = Some(alias.name.clone());
            }
            inner = &alias.expr;
        }
        // The optimized plan references the window node's output by a column
        // named after the window expression.  Relations may differ between
        // the projection and the grouping expression after a derived step
        // replaced a source (the step scan's columns are unqualified), so
        // also compare with relations stripped.
        let matches = inner == target
            || matches!(inner, Expr::Column(column) if column.name == target_display)
            || (strip_relations(inner.clone()).ok().as_ref() == Some(target)
                || strip_relations(target.clone()).ok().as_ref() == Some(inner));
        if matches {
            // Ignore the alias DataFusion generates from the expression text
            // when the user did not name the column.
            return match name {
                Some(name) if name != format!("{inner}") => Some(name),
                _ => None,
            };
        }
    }
    None
}
/// The expression under any aliases.
fn strip_alias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    expr
}
fn column_of(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Column(column) => Some(column),
        Expr::Alias(alias) => column_of(&alias.expr),
        _ => None,
    }
}
/// The SQL operator of a comparison.
pub(crate) fn compare_op_sql(op: CompareOp) -> &'static str {
    match op {
        CompareOp::Eq => "=",
        CompareOp::Ne => "<>",
        CompareOp::Lt => "<",
        CompareOp::Le => "<=",
        CompareOp::Gt => ">",
        CompareOp::Ge => ">=",
    }
}
/// Replace a timestamp literal produced by `CURRENT_TIMESTAMP` with a stable
/// placeholder.  DataFusion folds the function while planning, so without
/// this normalization the definition hash would change on every execution.
fn normalize_current_timestamp(expression: &str) -> String {
    const PREFIX: &str = "CAST('";
    const SUFFIX: &str = "' AS TIMESTAMP)";
    let mut out = String::with_capacity(expression.len());
    let mut rest = expression;
    while let Some(start) = rest.find(PREFIX) {
        let after = &rest[start + PREFIX.len()..];
        let Some(end) = after.find(SUFFIX) else {
            break;
        };
        let literal = &after[..end];
        // Only normalize date-time literals (CURRENT_TIMESTAMP), not arbitrary
        // string constants that happen to be cast to a timestamp.
        let time_like = literal.len() >= 19
            && literal.as_bytes().get(10) == Some(&b' ')
            && literal.as_bytes().get(13) == Some(&b':')
            && literal.as_bytes().get(16) == Some(&b':');
        out.push_str(&rest[..start + PREFIX.len()]);
        if time_like {
            out.push_str("<current_timestamp>");
        } else {
            out.push_str(literal);
        }
        out.push_str(SUFFIX);
        rest = &after[end + SUFFIX.len()..];
    }
    out.push_str(rest);
    out
}

/// Flink-specific syntax these tasks use, normalized before planning.
///
/// * `FOR SYSTEM_TIME AS OF <expr>` on a dimension table is a keyed lookup
///   (the task uses a primary-key dimension), so the temporal clause is
///   removed and the join is planned as a normal lookup.
/// * `PROCTIME()` is the statement's processing time; a temporal lookup no
///   longer reads it, and the planner prunes the column.
/// * `SPLIT(s, d)` is Flink's split; DataFusion's nested function is
///   `string_to_array`.
pub fn normalize_flink_sql(sql: &str) -> String {
    fn skip_ws(bytes: &[u8], mut index: usize) -> usize {
        while index < bytes.len() && bytes[index].is_ascii_whitespace() {
            index += 1;
        }
        index
    }
    fn read_word(sql: &str, index: usize) -> (&str, usize) {
        let bytes = sql.as_bytes();
        if index >= bytes.len()
            || (!bytes[index].is_ascii_alphabetic() && bytes[index] != b'_')
        {
            return ("", index);
        }
        let mut end = index + 1;
        while end < bytes.len()
            && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_')
        {
            end += 1;
        }
        (&sql[index..end], end)
    }

    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut index = 0;
    while index < bytes.len() {
        let rest = &sql[index..];
        if rest.starts_with("--") {
            let end = rest
                .find('\n')
                .map_or(bytes.len(), |offset| index + offset + 1);
            out.push_str(&sql[index..end]);
            index = end;
            continue;
        }
        if rest.starts_with("/*") {
            let end = rest
                .find("*/")
                .map_or(bytes.len(), |offset| index + offset + 2);
            out.push_str(&sql[index..end]);
            index = end;
            continue;
        }
        let byte = bytes[index];
        if byte == b'\'' || byte == b'"' || byte == b'`' {
            let start = index;
            index += 1;
            while index < bytes.len() {
                if bytes[index] == byte {
                    if index + 1 < bytes.len() && bytes[index + 1] == byte {
                        index += 2;
                        continue;
                    }
                    index += 1;
                    break;
                }
                index += 1;
            }
            out.push_str(&sql[start..index]);
            continue;
        }
        if byte.is_ascii_alphabetic() || byte == b'_' {
            let (word, end) = read_word(sql, index);
            index = end;
            if word.eq_ignore_ascii_case("FOR") {
                let mut cursor = skip_ws(bytes, index);
                let (system, end) = read_word(sql, cursor);
                if system.eq_ignore_ascii_case("SYSTEM_TIME") {
                    cursor = skip_ws(bytes, end);
                    let (as_word, end) = read_word(sql, cursor);
                    if as_word.eq_ignore_ascii_case("AS") {
                        cursor = skip_ws(bytes, end);
                        let (of_word, end) = read_word(sql, cursor);
                        if of_word.eq_ignore_ascii_case("OF") {
                            cursor = skip_ws(bytes, end);
                            let mut depth = 0i32;
                            while cursor < bytes.len() {
                                match bytes[cursor] {
                                    b'(' => depth += 1,
                                    b')' => {
                                        if depth == 0 {
                                            break;
                                        }
                                        depth -= 1;
                                    }
                                    b',' if depth == 0 => break,
                                    value
                                        if value.is_ascii_whitespace() && depth == 0 =>
                                    {
                                        break;
                                    }
                                    _ => {}
                                }
                                cursor += 1;
                            }
                            if out.chars().last().is_some_and(|c| !c.is_whitespace())
                                && cursor < bytes.len()
                                && !bytes[cursor].is_ascii_whitespace()
                            {
                                out.push(' ');
                            }
                            index = cursor;
                            continue;
                        }
                    }
                }
            } else if word.eq_ignore_ascii_case("PROCTIME") {
                let mut cursor = skip_ws(bytes, index);
                if cursor < bytes.len() && bytes[cursor] == b'(' {
                    cursor = skip_ws(bytes, cursor + 1);
                    if cursor < bytes.len() && bytes[cursor] == b')' {
                        out.push_str("CURRENT_TIMESTAMP");
                        index = cursor + 1;
                        continue;
                    }
                }
            } else if word.eq_ignore_ascii_case("SPLIT") {
                let cursor = skip_ws(bytes, index);
                if cursor < bytes.len() && bytes[cursor] == b'(' {
                    out.push_str("string_to_array");
                    index = cursor;
                    continue;
                }
            }
            out.push_str(word);
            continue;
        }
        let ch = sql[index..].chars().next().unwrap();
        out.push(ch);
        index += ch.len_utf8();
    }
    out
}

/// Stable definition identity.  FNV-1a over the canonical spec JSON: a change
/// in columns, keys or aggregate kind changes the hash and triggers a rebuild.
///
/// The generated value-count state table id is normalised away, so recreating
/// that table during a rebuild does not change the identity again.
pub fn definition_hash(spec: &ViewSpec) -> Result<String> {
    let mut normalized = spec.clone();
    match &mut normalized {
        ViewSpec::MinMax { state_table_id, .. }
        | ViewSpec::DistinctAgg { state_table_id, .. } => {
            *state_table_id = String::new();
        }
        ViewSpec::Join { state_table_id, .. }
        | ViewSpec::LookupJoin { state_table_id, .. } => {
            *state_table_id = None;
        }
        // The maintenance state table id is generated; the source definition
        // identity already covers its shape.
        ViewSpec::Sink {
            source_table_id,
            source_generation,
            ..
        } => {
            *source_table_id = String::new();
            *source_generation = 0;
        }
        // The planner folds `CURRENT_TIMESTAMP` to a literal at analysis
        // time.  It is a value, not a shape, so normalize it before hashing.
        ViewSpec::Row { output_exprs, .. } => {
            for expression in output_exprs {
                *expression = normalize_current_timestamp(expression);
            }
        }
        ViewSpec::MultiAgg {
            state_table_id,
            aggregates,
            ..
        } => {
            *state_table_id = None;
            for aggregate in aggregates {
                aggregate.call = normalize_current_timestamp(&aggregate.call);
            }
        }
        // The rejection reason depends on the analyzer's message, not on the
        // view's meaning.
        ViewSpec::Fallback {
            reason,
            partition_scope,
            ..
        } => {
            reason.clear();
            *partition_scope = None;
        }
        _ => {}
    }
    let bytes = serde_json::to_vec(&normalized)?;
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    Ok(format!("{hash:016x}"))
}
/// Collapse `Projection (outer)` over `Projection (inner)` by substituting the
/// inner projection's expressions into the outer one.  The optimizer keeps
/// both around a pruned subquery select list (a computed aggregate output, a
/// computed select list, say), and the shape analyzers expect one projection
/// over the shape's input.
fn collapse_projections(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Projection(outer) = plan else {
        return None;
    };
    let LogicalPlan::Projection(inner) = peel(&outer.input) else {
        return None;
    };
    // The inner projection's outputs, alias-free.
    let outputs = inner
        .schema
        .fields()
        .iter()
        .zip(&inner.expr)
        .map(|(field, expr)| (field.name().clone(), strip_alias(expr).clone()))
        .collect::<HashMap<_, _>>();
    let mut exprs = Vec::with_capacity(outer.expr.len());
    for (index, expr) in outer.expr.iter().enumerate() {
        let mut target = expr;
        while let Expr::Alias(aliased) = target {
            target = &aliased.expr;
        }
        // A subquery keeps its own scope; leave those shapes to the
        // subquery analyzers.
        if target
            .exists(|node| {
                Ok(matches!(
                    node,
                    Expr::ScalarSubquery(_) | Expr::Exists { .. } | Expr::InSubquery(_)
                ))
            })
            .unwrap_or(true)
        {
            return None;
        }
        // Every column the outer expression reads must be an inner output.
        let mut resolved = true;
        let substituted = target
            .clone()
            .transform_up(|node| match &node {
                Expr::Column(column) => match outputs.get(&column.name) {
                    Some(expression) => Ok(Transformed::yes(expression.clone())),
                    None => {
                        resolved = false;
                        Ok(Transformed::no(node))
                    }
                },
                _ => Ok(Transformed::no(node)),
            })
            .ok()?
            .data;
        if !resolved {
            return None;
        }
        // Keep the statement's output names: the replacement expressions
        // carry the inner names (or none for a computed one).
        let name = outer.schema.fields()[index].name().clone();
        exprs.push(Expr::Alias(Alias::new(
            substituted,
            None::<TableReference>,
            name,
        )));
    }
    // Keep the outer schema: above a derived step the inner input can carry
    // a schema that the rewrite has not refreshed, and the analyzer only
    // reads names and types from this projection.
    let projection =
        Projection::try_new_with_schema(exprs, inner.input.clone(), outer.schema.clone())
            .ok()?;
    Some(LogicalPlan::Projection(projection))
}

pub(crate) fn peel(plan: &LogicalPlan) -> &LogicalPlan {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => peel(&alias.input),
        _ => plan,
    }
}
pub(crate) fn resolve_table<'a>(
    tables: &'a HashMap<String, IvmTable>,
    name: &TableReference,
) -> Result<&'a IvmTable> {
    let full = name.to_string();
    if let Some(table) = tables.get(&full) {
        return Ok(table);
    }
    if let Some(schema) = name.schema()
        && let Some(table) = tables.get(&format!("{schema}.{}", name.table()))
    {
        return Ok(table);
    }
    tables.get(name.table()).ok_or_else(|| {
        rootcause::report!("source table {full} is not available to the analyzer")
    })
}
fn column_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column(column) => Some(column.name.clone()),
        Expr::Alias(alias) => column_name(&alias.expr),
        _ => None,
    }
}
fn is_plain_projection(projection: &Projection) -> bool {
    projection
        .expr
        .iter()
        .all(|expr| column_name(expr).is_some())
}
/// The plain columns of every argument of a multi-column aggregate
/// (`COUNT(DISTINCT a, b)`).
fn multi_column_args(args: &[Expr]) -> Result<Vec<String>> {
    if args.is_empty() {
        return Err(unsupported("COUNT(DISTINCT ...) needs an argument"));
    }
    args.iter()
        .map(|arg| single_column_arg(std::slice::from_ref(arg)))
        .collect()
}
fn single_column_arg(args: &[Expr]) -> Result<String> {
    match args {
        [expr] => column_name(expr)
            .ok_or_else(|| unsupported("aggregate arguments must be plain columns")),
        _ => Err(unsupported("aggregates take exactly one column argument")),
    }
}
/// An integer literal, for the top-k rank comparison.
/// The integer a `Limit` bound holds (`LIMIT` / `OFFSET` are expressions in
/// the plan).
fn limit_bound(expr: &Option<Box<Expr>>, what: &str) -> Result<Option<i64>> {
    match expr.as_deref().map(int_literal) {
        None => Ok(None),
        Some(Some(value)) => Ok(Some(value)),
        Some(None) => Err(unsupported(format!(
            "the {what} must be an integer literal"
        ))),
    }
}

fn int_literal(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(ScalarValue::Int8(Some(value)), _) => Some(i64::from(*value)),
        Expr::Literal(ScalarValue::Int16(Some(value)), _) => Some(i64::from(*value)),
        Expr::Literal(ScalarValue::Int32(Some(value)), _) => Some(i64::from(*value)),
        Expr::Literal(ScalarValue::Int64(Some(value)), _) => Some(*value),
        Expr::Literal(ScalarValue::UInt8(Some(value)), _) => Some(i64::from(*value)),
        Expr::Literal(ScalarValue::UInt16(Some(value)), _) => Some(i64::from(*value)),
        Expr::Literal(ScalarValue::UInt32(Some(value)), _) => Some(i64::from(*value)),
        Expr::Literal(ScalarValue::UInt64(Some(value)), _) => i64::try_from(*value).ok(),
        _ => None,
    }
}
fn compare_op(op: Operator) -> Result<CompareOp> {
    match op {
        Operator::Eq => Ok(CompareOp::Eq),
        Operator::NotEq => Ok(CompareOp::Ne),
        Operator::Lt => Ok(CompareOp::Lt),
        Operator::LtEq => Ok(CompareOp::Le),
        Operator::Gt => Ok(CompareOp::Gt),
        Operator::GtEq => Ok(CompareOp::Ge),
        _ => Err(unsupported(format!("comparison {op}"))),
    }
}
fn flip(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::Eq,
        CompareOp::Ne => CompareOp::Ne,
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::Le => CompareOp::Ge,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::Ge => CompareOp::Le,
    }
}
pub(crate) fn plan_label(plan: &LogicalPlan) -> &'static str {
    match plan {
        LogicalPlan::Projection(_) => "a projection",
        LogicalPlan::Filter(_) => "a filter",
        LogicalPlan::Aggregate(_) => "an aggregate",
        LogicalPlan::Window(_) => "a window",
        LogicalPlan::Sort(_) => "a sort",
        LogicalPlan::Limit(_) => "a limit",
        LogicalPlan::Join(_) => "a join",
        LogicalPlan::Union(_) => "a union",
        LogicalPlan::Distinct(_) => "SELECT DISTINCT",
        LogicalPlan::TableScan(_) => "a table scan",
        LogicalPlan::SubqueryAlias(_) => "a subquery alias",
        LogicalPlan::Subquery(_) => "a subquery",
        LogicalPlan::Unnest(_) => "UNNEST",
        LogicalPlan::Values(_) => "VALUES",
        LogicalPlan::Repartition(_) => "a repartition",
        LogicalPlan::EmptyRelation(_) => "an empty relation",
        _ => "an unsupported plan node",
    }
}

/// Whether the plan contains a user `Unnest` node, including inside an
/// embedded lateral/correlated subquery.  The `Unnest` that expands
/// `INTERSECT ALL` / `EXCEPT ALL` copies is the planner's, not the user's.
fn plan_contains_unnest(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply_with_subqueries(|node| {
        if matches!(node, LogicalPlan::Unnest(unnest) if !is_copies_unnest(unnest)) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// A general UNNEST is not an incremental shape: the expanded rows need a
/// stable element position, which neither DataFusion's `Unnest` nor its SQL
/// `WITH ORDINALITY` form provides.  The one maintained exception is the
/// fan-out shape recognized by `try_analyze_fanout` (one unnest over one
/// keyed source, positions assigned by the runtime); every other `UNNEST`
/// keeps this refusal instead of silently falling back.
///
/// This is a hard error (no [`UnsupportedShape`] attachment): silently
/// falling back to a full recompute is not acceptable for a fanout operator.
pub(crate) fn unnest_unsupported() -> rootcause::Report {
    rootcause::report!(
        "UNNEST is not maintained incrementally: expand the array upstream \
         into a keyed table with (parent_key..., element_index, element_value)"
    )
}

/// DataFusion 56 refuses any plan whose schema exposes the `__common_expr_N`
/// aliases its optimizer introduces (`check_plan`).  A derived step can
/// materialize such a hoisted column, and the refresh SQL then references
/// it, so rename both the aliases and their references to an internal
/// prefix before analysis.
pub(crate) fn rename_reserved_columns(plan: &LogicalPlan) -> Result<LogicalPlan> {
    let renamed = plan
        .clone()
        .transform_up_with_subqueries(|node| {
            node.map_expressions(|expr| {
                let renamed = expr.transform_up(|node| match node {
                    Expr::Alias(alias) if alias.name.starts_with("__common_expr") => {
                        Ok(Transformed::yes(Expr::Alias(Alias {
                            name: sanitized_common_expr(&alias.name),
                            ..alias
                        })))
                    }
                    Expr::Column(column) if column.name.starts_with("__common_expr") => {
                        Ok(Transformed::yes(Expr::Column(Column::new(
                            column.relation.clone(),
                            sanitized_common_expr(&column.name),
                        ))))
                    }
                    _ => Ok(Transformed::no(node)),
                })?;
                Ok(renamed)
            })
        })
        .map_err(|error| report!("rename reserved columns: {error}"))?
        .data;
    Ok(renamed)
}

fn sanitized_common_expr(name: &str) -> String {
    name.replacen("__common_expr", "__ivm_common_expr", 1)
}

pub(crate) fn unsupported(what: impl std::fmt::Display) -> rootcause::Report {
    rootcause::report!("unsupported incremental view shape: {what}")
        .attach(UnsupportedShape)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::test_helpers::*;

    #[tokio::test]
    async fn probe_scalar_subqueries() {
        let ctx = SessionContext::new();
        let table = MemTable::try_new(schema(), vec![vec![]]).unwrap();
        let dim = MemTable::try_new(schema(), vec![vec![]]).unwrap();
        ctx.register_table("src", Arc::new(table)).unwrap();
        ctx.register_table("dim", Arc::new(dim)).unwrap();
        for sql in [
            "select k, v from src where v > (select avg(v) from src)",
            "select k, v from src s where v > (select avg(v) from dim)",
            "select k, v, (select max(v) from dim) as m from src",
            "select k, v from src s where v > (select avg(v) from dim u where u.k = s.k)",
            "select k, v from src s where exists (select 1 from dim u where u.k = s.k)",
        ] {
            match ctx.sql(sql).await {
                Ok(df) => {
                    let plan = ctx.state().optimize(&df.logical_plan().clone()).unwrap();
                    println!("=== {sql}");
                    println!("{plan}");
                }
                Err(error) => println!("PLAN_ERR {sql}: {error}"),
            }
        }
    }

    /// The compaction-discovery chain shapes (join feeding a window with a
    /// filter above it, and a readiness aggregate over a lookup join) are
    /// not single-view shapes, but the analyzer routes each compound source
    /// to derived-step materialization instead of rejecting the statement.
    /// This pins that routing: the executor can maintain each statement
    /// from materialized join/window/aggregate steps.
    #[tokio::test]
    async fn chain_shapes_route_to_derived_steps() {
        fn table(name: &str, fields: Vec<Field>, pks: &[&str]) -> IvmTable {
            let mut t = source_table(name);
            t.schema = Arc::new(Schema::new(fields));
            t.primary_keys = pks.iter().map(|s| s.to_string()).collect();
            t
        }
        let int = |n: &str| Field::new(n, DataType::Int64, false);
        let txt = |n: &str| Field::new(n, DataType::Utf8, false);
        let refs = table(
            "refs_mv",
            vec![int("k"), txt("part"), int("commit_pos"), txt("commit_id")],
            &["k", "part", "commit_pos"],
        );
        let ops = table(
            "ops_mv",
            vec![
                int("k"),
                txt("part"),
                txt("commit_id"),
                txt("path"),
                int("is_del"),
                int("op_pos"),
            ],
            &["k", "part", "commit_id", "op_pos"],
        );
        let ready = table("ready_mv", vec![int("k"), txt("part")], &["k", "part"]);
        let commits = table(
            "commits_mv",
            vec![
                int("k"),
                txt("part"),
                txt("commit_id"),
                Field::new("committed", DataType::Boolean, true),
            ],
            &["k", "part", "commit_id"],
        );
        for (label, sql, tables) in [
            (
                "join+window+filter",
                "SELECT t.k, t.part, t.path, t.op_pos FROM (\
                 SELECT r.k, r.part, r.commit_pos, o.path, o.op_pos, o.is_del, \
                        SUM(o.is_del) OVER (PARTITION BY r.k, r.part, o.path \
                                            ORDER BY r.commit_pos, o.op_pos \
                                            ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS later_deletes \
                 FROM refs_mv r \
                 JOIN ops_mv o ON o.k = r.k AND o.part = r.part AND o.commit_id = r.commit_id \
                 JOIN ready_mv d ON d.k = r.k AND d.part = r.part) t \
                 WHERE t.later_deletes = 0 AND t.is_del = 0",
                vec![refs.clone(), ops.clone(), ready.clone()],
            ),
            (
                "ready aggregate over lookup",
                "SELECT r.k, r.part FROM refs_mv r \
                 LEFT JOIN commits_mv c ON c.k = r.k AND c.part = r.part \
                   AND c.commit_id = r.commit_id AND c.committed \
                 GROUP BY r.k, r.part \
                 HAVING count(*) = count(c.commit_id) \
                    AND count(*) = count(DISTINCT r.commit_id)",
                vec![refs.clone(), commits.clone()],
            ),
            (
                "ready decomposed: lookup join then aggregate",
                "SELECT k, part FROM (\
                 SELECT r.k AS k, r.part AS part, r.commit_id AS commit_id, c.commit_id AS matched \
                 FROM refs_mv r LEFT JOIN commits_mv c ON c.k = r.k AND c.part = r.part \
                   AND c.commit_id = r.commit_id AND c.committed) t \
                 GROUP BY k, part \
                 HAVING count(*) = count(matched) AND count(*) = count(DISTINCT commit_id)",
                vec![refs, commits],
            ),
        ] {
            let analyzed = analyze_multi(sql, tables).await;
            match analyzed {
                Ok(analyzed) => {
                    println!(
                        "chain shape {label}: maintained as {}",
                        analyzed.spec.kind()
                    )
                }
                Err(error) => {
                    let derived = error
                        .attachments()
                        .iter()
                        .any(|a| a.downcast_inner::<DerivedSource>().is_some());
                    assert!(
                        derived,
                        "chain shape {label} must route to derived steps: {error}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn analyzes_multi_aggregate_scalar_subqueries() {
        let tables = vec![source_table("src"), source_table("dim")];
        // WHERE: the threshold is one expression over two aggregates.
        let analyzed = analyze_multi(
            "select k, v from src s where v > \
             (select sum(u.v) + max(u.v) from dim u where u.k = s.k)",
            tables.clone(),
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            right_aggregate,
            match_predicate,
            ..
        } = analyzed.spec
        else {
            panic!("expected a semi join");
        };
        assert_eq!(right_aggregate.as_deref(), Some("(sum(v) + max(v))"));
        assert_eq!(
            normalized(match_predicate.as_deref()).as_deref(),
            Some("v > __ivm_right_agg")
        );

        // Select list: the direct value and a computed one.
        let analyzed = analyze_multi(
            "select k, \
             (select sum(u.v) + max(u.v) from dim u where u.k = s.k) as m \
             from src s",
            tables.clone(),
        )
        .await
        .unwrap();
        let ViewSpec::LeftAggregate {
            right_aggregate,
            aggregate_column,
            output_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left aggregate");
        };
        assert_eq!(right_aggregate, "(sum(v) + max(v))");
        assert_eq!(aggregate_column, "m");
        assert!(output_exprs.is_empty());

        let analyzed = analyze_multi(
            "select k, \
             (select sum(u.v) + max(u.v) from dim u where u.k = s.k) + 1 as m \
             from src s",
            tables.clone(),
        )
        .await
        .unwrap();
        let ViewSpec::LeftAggregate {
            right_aggregate,
            output_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left aggregate");
        };
        assert_eq!(right_aggregate, "(sum(v) + max(v))");
        assert_eq!(output_exprs.len(), 1);
        assert_eq!(
            normalized(Some(output_exprs[0].call.as_str())).as_deref(),
            Some("__ivm_right_agg + 1")
        );

        // HAVING: a global and a correlated lookup, both over two aggregates.
        for sql in [
            "select g, sum(v) from src group by g \
             having sum(v) > (select max(v) + min(v) from dim)",
            "select g, sum(v) from src group by g \
             having sum(v) > (select max(v) + min(v) from dim u where u.g = g)",
        ] {
            let analyzed = analyze_multi(sql, tables.clone()).await.unwrap();
            let ViewSpec::MultiAgg {
                having,
                having_lookup,
                ..
            } = analyzed.spec
            else {
                panic!("expected a multi aggregate");
            };
            assert_eq!(
                normalized(having.as_deref()).as_deref(),
                Some("sum_v > __ivm_lookup")
            );
            assert_eq!(
                having_lookup.expect("the lookup").aggregate,
                "(max(v) + min(v))"
            );
        }

        // A value over COUNT aggregates only has a non-NULL empty result, so
        // a per-key join cannot express it.
        let error = analyze_multi(
            "select k, v from src s where v > \
             (select count(u.v) + count(u.k) from dim u where u.k = s.k)",
            tables,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("several aggregates"), "{error}");
    }

    #[tokio::test]
    async fn analyzes_select_list_count_distinct_scalar_subqueries() {
        let tables = vec![source_table("src"), source_table("dim")];
        // DataFusion plans the correlated COUNT(DISTINCT) as two aggregate
        // levels; the view counts the distinct column over the dedup input.
        let analyzed = analyze_multi(
            "select k, \
             (select count(distinct u.v) from dim u where u.k = s.k) as c \
             from src s",
            tables.clone(),
        )
        .await
        .unwrap();
        let ViewSpec::LeftAggregate {
            right_aggregate,
            aggregate_column,
            count_zero,
            output_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left aggregate");
        };
        assert_eq!(right_aggregate, "count(DISTINCT v)");
        assert_eq!(aggregate_column, "c");
        assert!(count_zero);
        assert!(output_exprs.is_empty());

        // A computation over the count stays a computed output over the
        // materialized value, so the empty-set result (zero) is computed.
        let analyzed = analyze_multi(
            "select k, \
             (select count(distinct u.v) + 1 from dim u where u.k = s.k) as c \
             from src s",
            tables,
        )
        .await
        .unwrap();
        let ViewSpec::LeftAggregate {
            right_aggregate,
            count_zero,
            output_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left aggregate");
        };
        assert_eq!(right_aggregate, "count(DISTINCT v)");
        assert!(count_zero);
        assert_eq!(output_exprs.len(), 1);
        assert_eq!(
            normalized(Some(output_exprs[0].call.as_str())).as_deref(),
            Some("__ivm_right_agg + 1")
        );
    }

    /// The chain analysis follows the plan's per-join markers, so the
    /// maintained view reproduces what the plan itself executes.  This pins
    /// the optimizer's marker propagation against a data-level reference.
    #[tokio::test]
    async fn reads_the_null_safe_chain_results() {
        use datafusion::arrow::array::{Array, Int64Array};
        use datafusion::arrow::record_batch::RecordBatch;

        async fn run(sql: &str) -> (Vec<bool>, Vec<(i64, Option<i64>, Option<i64>)>) {
            let ctx = SessionContext::new();
            // One row per source, all with a NULL value key.
            for (name, k) in [("a", 1i64), ("b", 2), ("c", 3)] {
                let batch = RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("k", DataType::Int64, false),
                        Field::new("v", DataType::Int64, true),
                    ])),
                    vec![
                        Arc::new(Int64Array::from(vec![k])),
                        Arc::new(Int64Array::from(vec![None::<i64>])),
                    ],
                )
                .unwrap();
                let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
                ctx.register_table(name, Arc::new(table)).unwrap();
            }
            let plan = ctx.sql(sql).await.unwrap().logical_plan().clone();
            let optimized = ctx.state().optimize(&plan).unwrap();
            let mut markers = Vec::new();
            optimized
                .apply(|node| {
                    if let LogicalPlan::Join(join) = node {
                        markers.push(
                            join.null_equality
                                == datafusion::common::NullEquality::NullEqualsNull,
                        );
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            let batches = ctx
                .execute_logical_plan(optimized)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let mut rows = Vec::new();
            for batch in &batches {
                let k = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let bv = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let cv = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    let pick = |array: &Int64Array| {
                        if array.is_null(row) {
                            None
                        } else {
                            Some(array.value(row))
                        }
                    };
                    rows.push((k.value(row), pick(bv), pick(cv)));
                }
            }
            (markers, rows)
        }

        // A uniform null-safe chain matches the NULL pair.
        let (markers, rows) = run("select a.k, b.v, c.v from a \
             join b on a.v is not distinct from b.v \
             join c on b.v is not distinct from c.v")
        .await;
        assert_eq!(markers, vec![true, true]);
        assert_eq!(rows, vec![(1, None, None)]);

        // An outer null-safe comparison propagates inward; the plan (and the
        // view) then executes every step null-safely.
        let (markers, rows) = run("select a.k, b.v, c.v from a \
             join b on a.v = b.v \
             join c on b.v is not distinct from c.v")
        .await;
        assert_eq!(markers, vec![true, true]);
        assert_eq!(rows, vec![(1, None, None)]);

        // An inner null-safe join under a strict outer join simplifies to
        // strict: the extra NULL matches die at the outer strict condition.
        let (markers, rows) = run("select a.k, b.v, c.v from a \
             join b on a.v is not distinct from b.v \
             join c on b.v = c.v")
        .await;
        assert_eq!(markers, vec![false, false]);
        assert!(rows.is_empty());
    }

    #[tokio::test]
    async fn analyzes_derived_computed_outputs() {
        let tables = vec![source_table("src")];
        // A computed output over a derived aggregate table is composed into
        // the aggregate projection (the raw aggregate stays materialized).
        let analyzed = analyze_multi(
            "select g, s * 2 as s2 from \
             (select g, sum(v) as s from src group by g) t",
            tables.clone(),
        )
        .await
        .unwrap();
        let ViewSpec::MultiAgg { aggregates, .. } = analyzed.spec else {
            panic!("expected a multi aggregate");
        };
        assert_eq!(aggregates.len(), 2);
        assert_eq!(aggregates[1].column, "s2");
        assert_eq!(aggregates[1].call, "(sum(v) * 2)");

        // A computed select list over a derived computed projection is
        // substituted into the row expression.
        let analyzed = analyze_multi(
            "select k, v1 * 2 as v2 from (select k, v + 1 as v1 from src) t",
            tables,
        )
        .await
        .unwrap();
        let ViewSpec::Row {
            output_columns,
            output_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a row");
        };
        assert_eq!(output_columns, vec!["k".to_string(), "v2".to_string()]);
        assert_eq!(
            normalized(Some(output_exprs[1].as_str())).as_deref(),
            Some("v + 1 * 2")
        );
    }

    #[tokio::test]
    async fn analyzes_computed_unique_chain_output_as_a_derived_join() {
        let tables = vec![source_table("a"), source_table("b"), source_table("c")];
        let error = analyze_multi(
            "select a.k, a.v + b.v + c.v as total \
             from a join b on a.k = b.k join c on b.k = c.k",
            tables,
        )
        .await
        .unwrap_err();
        let source = error
            .attachments()
            .iter()
            .find_map(|attachment| attachment.downcast_inner::<DerivedSource>())
            .expect("a derived join source");
        assert!(matches!(source.plan, LogicalPlan::Join(_)));
    }

    #[tokio::test]
    async fn analyzes_single_sided_outer_joins() {
        let tables = vec![source_table("a"), source_table("b")];
        // The right side is keyed by the join keys, so a LEFT join keeps
        // every left row once: selecting only the left side is the left
        // table.
        let analyzed = analyze_multi(
            "select a.k, a.v * 2 as w from a left join b on a.k = b.k \
             where a.v > 5",
            tables.clone(),
        )
        .await
        .unwrap();
        let ViewSpec::Row {
            source_table_id,
            output_columns,
            output_exprs,
            filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a row");
        };
        assert_eq!(source_table_id, "table_a");
        assert_eq!(output_columns, vec!["k".to_string(), "w".to_string()]);
        assert_eq!(
            normalized(Some(output_exprs[1].as_str())).as_deref(),
            Some("v * 2")
        );
        assert_eq!(normalized(filter.as_deref()).as_deref(), Some("v > 5"));

        // A RIGHT join selecting only the right side, with the left keyed.
        let analyzed = analyze_multi(
            "select b.k, b.v from a right join b on a.k = b.k",
            tables.clone(),
        )
        .await
        .unwrap();
        let ViewSpec::Row {
            source_table_id, ..
        } = analyzed.spec
        else {
            panic!("expected a row");
        };
        assert_eq!(source_table_id, "table_b");

        // A pair-keyed outer join keeps the hidden identities of both sides,
        // so a single-sided payload stays maintainable even when the matched
        // side is not unique.
        let analyzed = analyze_multi(
            "select a.k, a.v from a left join b on a.v = b.v",
            tables.clone(),
        )
        .await
        .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::LeftJoin { .. }));
        // Selecting the padded side's key materializes it as its own nullable
        // column instead of reading the preserved key.
        let analyzed =
            analyze_multi("select b.k, b.v from a left join b on a.k = b.k", tables)
                .await
                .unwrap();
        let ViewSpec::LookupJoin { output_columns, .. } = analyzed.spec else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(output_columns.len(), 2);
        assert_eq!(output_columns[0].side, JoinSide::Right);
        assert_eq!(output_columns[0].column, "k");
        assert_eq!(output_columns[1].side, JoinSide::Right);
        assert_eq!(output_columns[1].column, "v");
    }

    #[test]
    fn fallback_definition_hash_ignores_the_reason() {
        let first = ViewSpec::Fallback {
            view_id: "view_1".to_string(),
            statement: "select 1".to_string(),
            tables: vec!["table_src".to_string()],
            reason: "unsupported incremental view shape: one".to_string(),
            partition_scope: None,
            mv_table_id: "table_mv".to_string(),
        };
        let mut second = first.clone();
        if let ViewSpec::Fallback { reason, .. } = &mut second {
            *reason = "unsupported incremental view shape: two".to_string();
        }
        assert_eq!(
            definition_hash(&first).unwrap(),
            definition_hash(&second).unwrap()
        );
        let mut third = first.clone();
        if let ViewSpec::Fallback { statement, .. } = &mut third {
            *statement = "select 2".to_string();
        }
        assert_ne!(
            definition_hash(&first).unwrap(),
            definition_hash(&third).unwrap()
        );
    }

    #[tokio::test]
    async fn rejects_distinct_correlated_aggregates() {
        async fn optimized(ctx: &SessionContext, sql: &str) -> LogicalPlan {
            let frame = ctx.sql(sql).await.unwrap();
            ctx.state().optimize(&frame.logical_plan().clone()).unwrap()
        }
        let ctx = SessionContext::new();
        let table = MemTable::try_new(schema(), vec![vec![]]).unwrap();
        let dim = MemTable::try_new(schema(), vec![vec![]]).unwrap();
        ctx.register_table("src", Arc::new(table)).unwrap();
        ctx.register_table("dim", Arc::new(dim)).unwrap();
        let tables = HashMap::from([
            ("src".to_string(), source_table("src")),
            ("dim".to_string(), source_table("dim")),
        ]);
        // The non-distinct correlated aggregates keep analyzing, and the
        // select-list COUNT(DISTINCT) is maintained by the two-level rewrite.
        for sql in [
            "select k, v from src s where v > (select sum(v) from dim u where u.k = s.k)",
            "select k, (select sum(v) from dim u where u.k = s.k) as m from src s",
            "select k, (select count(DISTINCT v) from dim u where u.k = s.k) as m from src s",
        ] {
            let plan = optimized(&ctx, sql).await;
            assert!(analyze_select(&plan, &tables, &request()).is_ok(), "{sql}");
        }
        // A DISTINCT aggregate is rejected explicitly instead of failing on
        // the distinct rewrite's internals later.
        for sql in [
            "select k, v from src s where v > (select sum(DISTINCT v) from dim u where u.k = s.k)",
            "select k, v from src s where v > (select avg(DISTINCT v) from dim u where u.k = s.k)",
            "select k, (select sum(DISTINCT v) from dim u where u.k = s.k) as m from src s",
            "select k, (select avg(DISTINCT v) from dim u where u.k = s.k) as m from src s",
        ] {
            let plan = optimized(&ctx, sql).await;
            let Err(error) = analyze_select(&plan, &tables, &request()) else {
                panic!("{sql} should be rejected");
            };
            let error = error.to_string();
            assert!(error.contains("DISTINCT"), "{sql}: {error}");
        }
    }

    #[tokio::test]
    async fn analyzes_projection_and_filters() {
        let analyzed = analyze("select v, k from src where v > 5 and g = 'a'")
            .await
            .unwrap();
        let ViewSpec::Row {
            output_columns,
            filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a row spec");
        };
        assert_eq!(output_columns, vec!["v".to_string(), "k".to_string()]);
        assert_eq!(
            normalized(filter.as_deref()).as_deref(),
            Some("v > 5 AND g = 'a'")
        );
    }

    #[tokio::test]
    async fn analyzes_is_null_filters_and_reversed_comparisons() {
        let analyzed = analyze("select k from src where g is null and 5 < v")
            .await
            .unwrap();
        let ViewSpec::Row { filter, .. } = analyzed.spec else {
            panic!("expected a row spec");
        };
        assert_eq!(
            normalized(filter.as_deref()).as_deref(),
            Some("g IS NULL AND 5 < v")
        );
    }

    #[tokio::test]
    async fn analyzes_ctes_and_derived_tables() {
        // The optimizer inlines plain CTEs, so they analyze as their inner
        // plan (the executor always analyzes the optimized plan).
        let analyzed = analyze_optimized(
            "with filtered as (select g, v from src where v > 5) \
             select g, sum(v) from filtered group by g",
        )
        .await
        .unwrap();
        let ViewSpec::SumCount {
            group_keys, filter, ..
        } = analyzed.spec
        else {
            panic!("expected a sum/count spec");
        };
        assert_eq!(group_keys, vec!["g".to_string()]);
        assert!(filter.is_some());

        // A CTE whose body is an aggregate keeps the aggregate shape.
        let analyzed = analyze_optimized(
            "with totals as (select g, sum(v) as s from src group by g) \
             select g, s from totals",
        )
        .await
        .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::SumCount { .. }));

        // A derived table with a predicate feeds the aggregate.
        let analyzed = analyze_optimized(
            "select t.g, sum(t.v) from (select g, v from src where v > 5) t \
             group by t.g",
        )
        .await
        .unwrap();
        let ViewSpec::SumCount { filter, .. } = analyzed.spec else {
            panic!("expected a sum/count spec");
        };
        assert!(filter.is_some());

        // A window under a derived table keeps the window shape.
        let analyzed = analyze_optimized(
            "select g, rn from (select g, row_number() over (partition by g order by v) as rn from src) t",
        )
        .await
        .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::Window { .. }));
    }

    #[tokio::test]
    async fn analyzes_select_distinct() {
        // The raw and the optimized plan describe the same count-only shape.
        let expected = ViewSpec::SumCount {
            view_id: "view_1".to_string(),
            source_table_id: "table_src".to_string(),
            mv_table_id: "table_mv".to_string(),
            group_keys: vec!["g".to_string()],
            group_exprs: Vec::new(),
            value_column: None,
            value_expr: None,
            count_column: None,
            aggregate_filter: None,
            filter: None,
            having: None,
            average: false,
        };
        let raw = analyze("select distinct g from src").await.unwrap();
        assert_eq!(raw.spec, expected);
        let optimized = analyze_optimized("select distinct g from src")
            .await
            .unwrap();
        assert_eq!(optimized.spec, expected);

        // Several columns and a WHERE clause.
        let analyzed = analyze_optimized("select distinct k, g from src where v > 5")
            .await
            .unwrap();
        let ViewSpec::SumCount {
            group_keys,
            value_column,
            filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a sum/count spec");
        };
        assert_eq!(group_keys, vec!["k".to_string(), "g".to_string()]);
        assert_eq!(value_column, None);
        assert_eq!(normalized(filter.as_deref()).as_deref(), Some("v > 5"));

        // The definition equals an explicit count-only group by.
        let counted = analyze_optimized("select g, count(*) from src group by g")
            .await
            .unwrap();
        assert_eq!(optimized.spec, counted.spec);
        assert_eq!(optimized.definition_hash, counted.definition_hash);

        // Computed distinct expressions are rejected.
        assert!(
            analyze_optimized("select distinct v + 1 from src")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn analyzes_aggregate_where() {
        let analyzed = analyze("select g, sum(v) from src where v > 5 group by g")
            .await
            .unwrap();
        let ViewSpec::SumCount { filter, .. } = analyzed.spec else {
            panic!("expected a sum/count spec");
        };
        assert_eq!(normalized(filter.as_deref()).as_deref(), Some("v > 5"));

        let analyzed = analyze("select g, max(v) from src where v > 5 group by g")
            .await
            .unwrap();
        let ViewSpec::MinMax { filter, .. } = analyzed.spec else {
            panic!("expected a min/max spec");
        };
        assert_eq!(normalized(filter.as_deref()).as_deref(), Some("v > 5"));

        let analyzed =
            analyze("select g, count(distinct v) from src where v > 5 group by g")
                .await
                .unwrap();
        let ViewSpec::DistinctAgg { filter, .. } = analyzed.spec else {
            panic!("expected a distinct spec");
        };
        assert_eq!(normalized(filter.as_deref()).as_deref(), Some("v > 5"));
    }

    #[tokio::test]
    async fn analyzes_aggregate_where_on_the_optimized_plan() {
        let ctx = SessionContext::new();
        let table = MemTable::try_new(schema(), vec![vec![]]).unwrap();
        ctx.register_table("src", Arc::new(table)).unwrap();
        let dataframe = ctx
            .sql("select g, sum(v) from src where v > 5 and g <> 'x' group by g")
            .await
            .unwrap();
        let optimized = dataframe.into_optimized_plan().unwrap();
        let tables = HashMap::from([("src".to_string(), source_table("src"))]);
        let analyzed = analyze_select(&optimized, &tables, &request()).unwrap();
        let ViewSpec::SumCount { filter, .. } = analyzed.spec else {
            panic!("expected a sum/count spec");
        };
        assert_eq!(
            normalized(filter.as_deref()).as_deref(),
            Some("v > 5 AND g <> 'x'")
        );
    }

    #[tokio::test]
    async fn analyzes_row_where_on_the_optimized_plan() {
        // The optimizer pushes the projection and (with an exact pushdown
        // provider) the filter into the table scan.
        let ctx = SessionContext::new();
        let table = MemTable::try_new(schema(), vec![vec![]]).unwrap();
        ctx.register_table("src", Arc::new(table)).unwrap();
        let dataframe = ctx
            .sql("select v, k from src where v > 5 and g = 'a'")
            .await
            .unwrap();
        let optimized = dataframe.into_optimized_plan().unwrap();
        let tables = HashMap::from([("src".to_string(), source_table("src"))]);
        let analyzed = analyze_select(&optimized, &tables, &request()).unwrap();
        let ViewSpec::Row {
            output_columns,
            filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a row spec");
        };
        assert_eq!(output_columns, vec!["v".to_string(), "k".to_string()]);
        assert_eq!(
            normalized(filter.as_deref()).as_deref(),
            Some("v > 5 AND g = 'a'")
        );
    }

    #[tokio::test]
    async fn rejects_subquery_filters() {
        assert!(
            analyze(
                "select g, sum(v) from src where v > (select max(k) from src) group by g"
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn rejects_unsupported_shapes() {
        // AVG mixes with MIN/MAX through the multi-aggregate view.
        let mixed = analyze("select g, avg(v), min(v) from src group by g")
            .await
            .unwrap();
        assert!(matches!(mixed.spec, ViewSpec::MultiAgg { .. }));
        // DISTINCT ON has no view kind.
        assert!(
            analyze("select distinct on (g) k, g from src")
                .await
                .is_err()
        );
        // HAVING mixing aggregate kinds falls back to the multi-aggregate
        // view (the mixed statement above is already asserted).
        assert!(matches!(
            analyze("select g, sum(v) from src group by g having max(v) > 0")
                .await
                .unwrap()
                .spec,
            ViewSpec::MultiAgg { .. }
        ));
        assert!(analyze("select k + 1 from src").await.is_err());
        // Same-named payloads from both sides get distinct physical columns.
        let joined = analyze_optimized("select * from src a join src b on a.k = b.k")
            .await
            .unwrap();
        assert!(matches!(joined.spec, ViewSpec::Join { .. }));
    }

    #[tokio::test]
    async fn rejects_unmaintained_shapes() {
        // A computed column (or scalar subquery) above an aggregate.
        assert!(
            analyze_optimized("select g, sum(v) + 1 from src group by g")
                .await
                .is_err()
        );
        assert!(
            analyze_optimized("select g, (select max(v) from src) from src group by g",)
                .await
                .is_err()
        );
        // A multi-column DISTINCT needs a GROUP BY.
        assert!(
            analyze_optimized("select count(distinct g, v) from src")
                .await
                .is_err()
        );
        // DISTINCT ON plans as first_value aggregates and is maintained by
        // the recompute view (see analyzes_distinct_on).
        let distinct_on = analyze_optimized("select distinct on (g) g, v from src")
            .await
            .unwrap();
        assert!(matches!(distinct_on.spec, ViewSpec::MultiAgg { .. }));
    }

    #[tokio::test]
    async fn rejects_unsupported_join_and_union_shapes() {
        // A single-sided outer join selecting the padded side's key
        // materializes that key as its own nullable output column.
        let analyzed =
            analyze_optimized("select b.k from src a left join src b on a.k = b.k")
                .await
                .unwrap();
        let ViewSpec::LookupJoin { output_columns, .. } = analyzed.spec else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(output_columns.len(), 1);
        assert_eq!(output_columns[0].side, JoinSide::Right);
        assert_eq!(output_columns[0].column, "k");
        // A null-safe join needs plain columns as its keys: a computed key
        // would be compared null-safely too.
        assert!(
            analyze_optimized(
                "select a.k, a.v, b.v from src a join src b \
                 on a.v + 1 is not distinct from b.v"
            )
            .await
            .is_err()
        );
        // A cross-side residual materializes the columns it compares, even
        // when the two sides share payload names.
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v from src a join src b on a.k = b.k and a.g < b.g",
        )
        .await
        .unwrap();
        let ViewSpec::Join {
            pair_filter,
            output_columns,
            ..
        } = analyzed.spec
        else {
            panic!("expected an inner join spec");
        };
        assert!(pair_filter.is_some());
        assert_eq!(output_columns.len(), 4);
        // UNION ALL branches must keep the primary keys of keyed sources and
        // have matching output schemas.
        let left = source_table("a");
        let right = source_table("b");
        assert!(
            analyze_multi(
                "select g from a union all select g from b",
                vec![left.clone(), right.clone()]
            )
            .await
            .is_err()
        );
        // DataFusion coerces a mismatched branch value to the union's output
        // type (`v` becomes a string here), so this one is maintained; the
        // missing-key branch above remains the rejection check.
    }

    #[test]
    fn normalizes_flink_temporal_and_function_syntax() {
        let sql = "select b.*, proctime() as p from t b \n\
             left join dim FOR SYSTEM_TIME AS OF b.p d on b.k = d.k \n\
             cross join unnest(split(b.items, ',')) as u(item)";
        let normalized = normalize_flink_sql(sql);
        assert!(
            normalized.contains("CURRENT_TIMESTAMP as p"),
            "{normalized}"
        );
        assert!(normalized.contains("left join dim"), "{normalized}");
        assert!(normalized.contains("d on b.k = d.k"), "{normalized}");
        assert!(
            normalized.contains("string_to_array(b.items, ',')"),
            "{normalized}"
        );
        assert!(!normalized.to_ascii_uppercase().contains("FOR SYSTEM_TIME"));
        assert!(!normalized.to_ascii_uppercase().contains("PROCTIME"));
        assert!(!normalized.to_ascii_uppercase().contains("SPLIT("));

        // String literals and comments are untouched.
        let literal = "select 'FOR SYSTEM_TIME AS OF x', split -- proctime()\n";
        assert_eq!(normalize_flink_sql(literal), literal);
    }

    #[tokio::test]
    async fn rejects_unnest_with_upstream_expansion_guidance() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new(
                "items",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
        ]));
        let table = IvmTable {
            table_id: "table_src".to_string(),
            table_name: "src".to_string(),
            namespace: "default".to_string(),
            domain: "public".to_string(),
            creator: String::new(),
            table_path: "file:///tmp/src".to_string(),
            schema: schema.clone(),
            range_partition_columns: Vec::new(),
            internal_columns: Vec::new(),
            primary_keys: vec!["k".to_string()],
            bucket_columns: Vec::new(),
            hash_bucket_num: "1".to_string(),
            cdc_column: None,
            file_format: PhysicalFormat::Parquet,
            allow_fallback: true,
        };
        let ctx = SessionContext::new();
        let mem = MemTable::try_new(schema, vec![vec![]]).unwrap();
        ctx.register_table("src", Arc::new(mem)).unwrap();
        let frame = ctx
            .table("src")
            .await
            .unwrap()
            .unnest_columns(&["items"])
            .unwrap();
        let tables = HashMap::from([("src".to_string(), table)]);
        let error = analyze_select(&frame.logical_plan().clone(), &tables, &request())
            .unwrap_err();
        let message = format!("{error:?}");
        assert!(message.contains("UNNEST"), "{message}");
        assert!(message.contains("element_index"), "{message}");

        // The Flink-shaped cross join is planned as a lateral subquery; the
        // analyzer still recognizes the Unnest inside it.
        let cross = ctx
            .sql(
                "select s.k, item from src s \
                 cross join unnest(s.items) as u(item)",
            )
            .await
            .unwrap();
        let error =
            analyze_select(cross.logical_plan(), &tables, &request()).unwrap_err();
        let message = format!("{error:?}");
        assert!(message.contains("UNNEST"), "{message}");
        assert!(message.contains("element_index"), "{message}");

        // The executor analyzes the optimized plan; optimization keeps the
        // lateral subquery's Unnest.
        let optimized = ctx.state().optimize(cross.logical_plan()).unwrap();
        let error = analyze_select(&optimized, &tables, &request()).unwrap_err();
        let message = format!("{error:?}");
        assert!(message.contains("UNNEST"), "{message}");
        assert!(message.contains("element_index"), "{message}");
    }

    #[tokio::test]
    async fn definition_hash_is_stable_and_shape_sensitive() {
        let first = analyze("select g, sum(v) from src group by g")
            .await
            .unwrap();
        let second = analyze("select g, sum(v) from src group by g")
            .await
            .unwrap();
        assert_eq!(first.definition_hash, second.definition_hash);

        let other = analyze("select g, sum(k) from src group by g")
            .await
            .unwrap();
        assert_ne!(first.definition_hash, other.definition_hash);
    }
}
