// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Logical optimizer rule that turns `text_match(column, query)` filters on
//! LakeSoul tables into a text-index candidate scan.
//!
//! The rule recognizes
//!
//! ```text
//! Limit(fetch=k)
//! └── [Projection]*
//!     └── [Sort]             ORDER BY text_score(column, query) DESC
//!         └── [Projection]*
//!             └── Filter(P)  with a text_match(column, query) term in P
//!                 └── [Projection / Filter]*
//!                     └── TableScan
//! ```
//!
//! and appends the internal search marker to `TableScan.filters`; the
//! provider's `scan` turns that into a text-index candidate read.
//!
//! * Without a `Sort` (a filter-only query with a finite `LIMIT`), the
//!   predicate remains above the scan and is evaluated exactly, removing
//!   stale index candidates.  The scan may return score-ordered candidates
//!   because an unordered `LIMIT` accepts any `k` matching rows.
//! * With `ORDER BY text_score(column, query) DESC`, the rule removes the
//!   `Sort` and marks the search as ordered; the scan then returns the
//!   global top-`k` by BM25 score.  `text_score` cannot be projected into
//!   the result yet (the score column is not part of the table schema).
//! * With any other `Sort` (for example `ORDER BY id`), the rule leaves the
//!   query untouched.  The score-ordered candidate path cannot guarantee an
//!   arbitrary ordering: every match would be needed before the final sort
//!   and limit, so the ordinary exact scan, sort and limit run instead.
//!
//! Without a finite `LIMIT` the rule does not rewrite (the index path
//! returns only the top candidates); such queries fall back to an exact full
//! scan filtered by the `text_match` UDF.

use std::sync::Arc;

use datafusion::common::Result as DFResult;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::datasource::default_table_source::DefaultTableSource;
use datafusion::logical_expr::TableSource;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Expr, Filter, LogicalPlan, Operator, Sort, TableScan};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use crate::datasource::table_provider::LakeSoulTableProvider;
use crate::text_index::TextIndexTableConfig;
use crate::udf::text_search_marker::{
    TEXT_SCORE_FUNCTION, find_user_text_match, is_marker_expr, marker_expr,
    parse_text_match_call, parse_text_score_call, rewrite_with_configs,
};

/// Logical optimizer rule for the text-search pushdown (see module docs).
#[derive(Debug, Default)]
pub struct TextSearchPushdownRule;

/// The pushdown parameters detected on the plan path.
struct Detected {
    column: String,
    query: String,
    top_k: usize,
    /// `ORDER BY text_score(column, query) DESC` was present.
    order_by: bool,
    /// Predicates other than the detected `text_match` term exist on the
    /// path (or were pushed into the scan).  The index candidate path cannot
    /// apply them before top-k, so the scan must read exact visible rows.
    force_exact: bool,
    /// Output name of every projected `text_score(column, query)` call, so
    /// `ORDER BY <alias> DESC` can be recognized as a relevance sort.
    score_aliases: std::collections::HashMap<String, (String, String)>,
    source: Arc<dyn TableSource>,
}

impl OptimizerRule for TextSearchPushdownRule {
    fn name(&self) -> &str {
        "lakesoul_text_search_pushdown"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        // The rewrite replaces the relevance sort with the index's ordering
        // and moves `text_score` into the index node: neither can see the rows
        // a block has staged for this table. Leave the plan alone then.
        let Some(found) = detect(&plan) else {
            // Even without an ordered, limited index search, the residual
            // `text_match` must use the table's analyzer rather than the
            // UDF's default tokenizer.
            return configure_text_matches(plan);
        };
        if crate::write_mode::table_source_has_staged_writes(&found.source) {
            return configure_text_matches(plan);
        }
        let Some(with_marker) = rewrite_plan(plan.clone(), &found, true) else {
            return configure_text_matches(plan);
        };
        let configured = configure_text_matches(with_marker)?;
        Ok(Transformed::yes(configured.data))
    }
}

/// Match the plan shape described in the module docs and collect the search
/// parameters.
fn detect(plan: &LogicalPlan) -> Option<Detected> {
    // The finite `LIMIT` may still be a `Limit` node, or `LimitPushdown` may
    // have already folded it into the relevance `Sort`'s fetch.  An ordered
    // query with `OFFSET` must collect `OFFSET + LIMIT` candidates from the
    // scan: the outer `Limit(skip, fetch)` drops the first `skip` rows, so a
    // scan truncated to `fetch` alone would return an incomplete window.
    let (top_k, mut current) = match plan {
        LogicalPlan::Limit(limit) => {
            let fetch = fetch_value(limit.fetch.as_deref())?;
            if fetch == 0 {
                return None;
            }
            let skip = match limit.skip.as_deref() {
                Some(skip) => fetch_value(Some(skip))?,
                None => 0,
            };
            let top_k = fetch.checked_add(skip)?;
            (top_k, Arc::clone(&limit.input))
        }
        LogicalPlan::Sort(sort) => (sort.fetch?, Arc::new(plan.clone())),
        _ => return None,
    };
    if top_k == 0 {
        return None;
    }
    // Deep pagination is a correctness fallback, not an error: keep the
    // marker so score projections still work, but force exact scoring and
    // bound the marker value.  The outer Limit(skip, fetch) still produces
    // the requested window from the complete, exactly ordered row set.
    let deep_pagination = top_k > MAX_TEXT_SEARCH_CANDIDATES;
    let top_k = top_k.min(MAX_TEXT_SEARCH_CANDIDATES);

    let mut order_by = false;
    let mut sort_key: Option<(String, String)> = None;
    let mut filter_key: Option<(String, String)> = None;
    // Every predicate on the path, so residual filters can disable the
    // candidate path when they cannot be applied before top-k.
    let mut predicates: Vec<Expr> = Vec::new();
    // Every `text_score(column, query)` projected above the filter.
    let mut projected_scores: Vec<(String, String)> = Vec::new();
    let mut score_aliases: std::collections::HashMap<String, (String, String)> =
        std::collections::HashMap::new();
    // `ORDER BY <column> DESC` where the column is a projected score alias;
    // resolved against `score_aliases` once the projections are seen.
    let mut sort_alias: Option<String> = None;
    loop {
        match current.as_ref() {
            LogicalPlan::Projection(projection) => {
                for (index, expr) in projection.expr.iter().enumerate() {
                    let mut calls = Vec::new();
                    collect_text_score_calls(expr, &mut calls);
                    for key in calls {
                        projected_scores.push(key.clone());
                        // A bare call keeps its display name; an alias uses
                        // the user-provided one.
                        let name = projection.schema.field(index).name().clone();
                        score_aliases.insert(name, key);
                    }
                }
                current = Arc::clone(&projection.input);
            }
            LogicalPlan::Sort(sort) => {
                // Only the relevance order may be served by the scan's
                // score-ordered top-k.  A relevance sort must be the only one
                // and sit above the filter.  A projected score alias is
                // resolved against the projections below; every other sort
                // (including `ORDER BY id` and any ascending sort) keeps the
                // exact scan + Sort + Limit plan: truncating candidates by
                // score first could drop rows that belong in the requested
                // order, for example the smallest primary keys when many
                // matches share the candidate budget.
                if sort_contains_text_score(sort) {
                    if order_by || filter_key.is_some() {
                        return None;
                    }
                    let key = text_score_sort_key(sort)?;
                    sort_key = Some(key);
                    order_by = true;
                } else if sort.expr.len() == 1
                    && !sort.expr[0].asc
                    && let Expr::Column(column) = &sort.expr[0].expr
                {
                    // `ORDER BY score DESC` over a projected alias.
                    if sort_alias.is_some() {
                        return None;
                    }
                    sort_alias = Some(column.name.clone());
                } else {
                    return None;
                }
                current = Arc::clone(&sort.input);
            }
            LogicalPlan::Filter(filter) => {
                if filter_key.is_none() {
                    filter_key = find_user_text_match(&filter.predicate);
                }
                predicates.push(filter.predicate.as_ref().clone());
                current = Arc::clone(&filter.input);
            }
            LogicalPlan::TableScan(scan) => {
                if scan.filters.iter().any(is_marker_expr) {
                    return None;
                }
                let (column, query) = filter_key?;
                let key = (column.clone(), query.clone());
                if let Some(sort_alias) = &sort_alias {
                    if score_aliases.get(sort_alias) != Some(&key) {
                        return None;
                    }
                    sort_key = Some(key.clone());
                    order_by = true;
                }
                if let Some(sort_key) = &sort_key
                    && *sort_key != key
                {
                    return None;
                }
                // A projected score must refer to the same search; anything
                // else is left to the (unsupported) scalar evaluation.
                if projected_scores.iter().any(|projected| *projected != key) {
                    return None;
                }
                // DataFusion leaves pushed predicates in `TableScan.filters`
                // while keeping its own `FilterExec` above the scan.  Those
                // predicates, like filters above the scan, must run before
                // LIMIT; the candidate path cannot do that, so force exact
                // visible rows whenever one exists besides the search match.
                // Range-partition predicates are the exception: when they
                // were pushed and prune whole partitions, every row of every
                // remaining file satisfies them, so they cannot hide matches
                // from the index candidate budget.
                let pushed: Vec<Expr> = scan
                    .filters
                    .iter()
                    .filter(|filter| !is_marker_expr(filter))
                    .flat_map(|filter| split_conjunction(filter))
                    .cloned()
                    .collect();
                predicates.extend(pushed.iter().cloned());
                let range_partitions = scan
                    .source
                    .downcast_ref::<DefaultTableSource>()
                    .and_then(|source| {
                        source
                            .table_provider
                            .as_ref()
                            .downcast_ref::<LakeSoulTableProvider>()
                    })
                    .map(|provider| provider.range_partition_columns().to_vec())
                    .unwrap_or_default();
                let force_exact = deep_pagination
                    || has_residual_predicates(
                        &predicates,
                        &pushed,
                        &range_partitions,
                        &key,
                    );
                return Some(Detected {
                    column,
                    query,
                    top_k,
                    order_by,
                    force_exact,
                    score_aliases,
                    source: Arc::clone(&scan.source),
                });
            }
            _ => return None,
        }
    }
}

/// Whether any conjunct on the path is a predicate other than the exact
/// `text_match(column, query)` that produced the search.
///
/// The index candidate path applies only the search match before top-k.  Any
/// broader predicate, including one pushed into `TableScan.filters`, could
/// discard top candidates and hide lower-ranked matches, so it forces the
/// exact-row path where the plan's `FilterExec` runs before LIMIT.
///
/// A pushed filter that references only range-partition columns is safe: the
/// provider prunes whole partitions with it before listing files, so every
/// row the scan can return already satisfies it.
fn has_residual_predicates(
    predicates: &[Expr],
    pushed: &[Expr],
    range_partitions: &[String],
    key: &(String, String),
) -> bool {
    predicates
        .iter()
        .flat_map(|predicate| split_conjunction(predicate))
        .any(|conjunct| {
            if is_exact_user_text_match(conjunct)
                && parse_text_match_call(conjunct).as_ref() == Some(key)
            {
                return false;
            }
            if is_safe_partition_filter(conjunct, pushed, range_partitions) {
                return false;
            }
            true
        })
}

/// A conjunct that only references range-partition columns and was pushed to
/// the scan, so the provider evaluates it by pruning partitions exactly.
///
/// Only plain comparisons (and AND/OR of them) over partition columns and
/// literals qualify.  `prune_partitions` ignores a filter it cannot evaluate
/// physically; restricting to expressions DataFusion always supports keeps
/// the safety argument independent of that fallback.
fn is_safe_partition_filter(
    expr: &Expr,
    pushed: &[Expr],
    range_partitions: &[String],
) -> bool {
    if range_partitions.is_empty() {
        return false;
    }
    let refs = expr.column_refs();
    if refs.is_empty()
        || !refs
            .iter()
            .all(|column| range_partitions.contains(&column.name))
    {
        return false;
    }
    is_simple_partition_predicate(expr) && pushed.iter().any(|pushed| pushed == expr)
}

/// Comparisons and boolean combinations over columns/literals only.
fn is_simple_partition_predicate(expr: &Expr) -> bool {
    let Expr::BinaryExpr(binary) = expr else {
        return false;
    };
    match binary.op {
        Operator::And | Operator::Or => {
            is_simple_partition_predicate(&binary.left)
                && is_simple_partition_predicate(&binary.right)
        }
        Operator::Eq
        | Operator::NotEq
        | Operator::Lt
        | Operator::LtEq
        | Operator::Gt
        | Operator::GtEq => {
            is_partition_operand(&binary.left) && is_partition_operand(&binary.right)
        }
        _ => false,
    }
}

fn is_partition_operand(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(_) | Expr::Literal(_, _))
}

/// Whether a `Sort` is the relevance order of the detected search, either
/// written directly as `text_score(...) DESC` or as `ORDER BY <alias> DESC`
/// where the alias projects the score.
fn sort_is_relevance_order(sort: &Sort, found: &Detected) -> bool {
    if text_score_sort_key(sort) == Some((found.column.clone(), found.query.clone())) {
        return true;
    }
    if sort.expr.len() != 1 || sort.expr[0].asc {
        return false;
    }
    let Expr::Column(column) = &sort.expr[0].expr else {
        return false;
    };
    found.score_aliases.get(&column.name)
        == Some(&(found.column.clone(), found.query.clone()))
}

/// Append every `text_score(column, query)` call inside an expression.
fn collect_text_score_calls(expr: &Expr, out: &mut Vec<(String, String)>) {
    let _ = expr.apply(|node| {
        if let Some((column, query)) = parse_text_score_call(node) {
            out.push((column, query));
        }
        Ok(TreeNodeRecursion::Continue)
    });
}

/// The sort key of `ORDER BY text_score(column, query) DESC`, when the sort
/// has exactly that one descending expression.
fn text_score_sort_key(sort: &Sort) -> Option<(String, String)> {
    if sort.expr.len() != 1 || sort.expr[0].asc {
        return None;
    }
    parse_text_score_call(&sort.expr[0].expr)
}

/// Whether a sort expression tree references `text_score`.
fn sort_contains_text_score(sort: &Sort) -> bool {
    sort.expr
        .iter()
        .any(|sort_expr| expr_contains_text_score(&sort_expr.expr))
}

fn expr_contains_text_score(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(call) => {
            call.func.name() == TEXT_SCORE_FUNCTION
                || call.args.iter().any(expr_contains_text_score)
        }
        Expr::BinaryExpr(binary) => {
            expr_contains_text_score(&binary.left)
                || expr_contains_text_score(&binary.right)
        }
        Expr::Cast(cast) => expr_contains_text_score(&cast.expr),
        Expr::Alias(alias) => expr_contains_text_score(&alias.expr),
        _ => false,
    }
}

/// Upper bound on the score-ordered top-k budget (`LIMIT + OFFSET`) for the
/// candidate path.  Deeper pagination keeps the plan shape but forces the
/// exact scan so the request cannot allocate an unbounded score top-k heap.
const MAX_TEXT_SEARCH_CANDIDATES: usize = 10_000;

/// Evaluate a literal `LIMIT` fetch expression.
fn fetch_value(fetch: Option<&Expr>) -> Option<usize> {
    match fetch? {
        Expr::Literal(datafusion::common::ScalarValue::Int64(Some(v)), _) => {
            Some((*v).max(0) as usize)
        }
        Expr::Literal(datafusion::common::ScalarValue::UInt64(Some(v)), _) => {
            Some(*v as usize)
        }
        Expr::Literal(datafusion::common::ScalarValue::Int32(Some(v)), _) => {
            Some((*v).max(0) as usize)
        }
        Expr::Literal(datafusion::common::ScalarValue::UInt32(Some(v)), _) => {
            Some(*v as usize)
        }
        _ => None,
    }
}

/// Rewrite a user-facing two-argument `text_match` on this filter node to
/// the table's configured analyzer form, so physical evaluation does not
/// silently fall back to the UDF's default tokenizer.
///
/// The optimizer calls a top-down rule on every node, so configure only the
/// node given here. Rewriting descendants while visiting an ancestor would
/// turn the predicate into the configured form before the pushdown rule sees
/// the child `Sort`/`Limit`, preventing index pushdown.
fn configure_text_matches(plan: LogicalPlan) -> DFResult<Transformed<LogicalPlan>> {
    let LogicalPlan::Filter(filter) = &plan else {
        return Ok(Transformed::no(plan));
    };
    if find_user_text_match(&filter.predicate).is_none() {
        return Ok(Transformed::no(plan));
    }
    let Some(configs) = table_scan_text_configs(&filter.input) else {
        return Ok(Transformed::no(plan));
    };
    let predicate = rewrite_with_configs(&filter.predicate, &configs);
    if predicate == filter.predicate {
        return Ok(Transformed::no(plan));
    }
    Ok(Transformed::yes(LogicalPlan::Filter(Filter::new(
        predicate,
        Arc::clone(&filter.input),
    ))))
}

/// The text-index configuration of the LakeSoul table directly under a
/// filter, when there is one.
fn table_scan_text_configs(plan: &LogicalPlan) -> Option<Vec<TextIndexTableConfig>> {
    match plan {
        LogicalPlan::TableScan(scan) => {
            let source = scan.source.downcast_ref::<DefaultTableSource>()?;
            let provider = source
                .table_provider
                .as_ref()
                .downcast_ref::<LakeSoulTableProvider>()?;
            Some(provider.text_index_configs.clone())
        }
        LogicalPlan::Projection(projection) => table_scan_text_configs(&projection.input),
        LogicalPlan::Filter(filter) => table_scan_text_configs(&filter.input),
        LogicalPlan::SubqueryAlias(alias) => table_scan_text_configs(&alias.input),
        LogicalPlan::Sort(sort) => table_scan_text_configs(&sort.input),
        LogicalPlan::Limit(limit) => table_scan_text_configs(&limit.input),
        _ => None,
    }
}

/// A single user-facing `text_match(column, query)` call, not a conjunction
/// with other predicates.
fn is_exact_user_text_match(expr: &Expr) -> bool {
    let Expr::ScalarFunction(call) = expr else {
        return false;
    };
    if call.func.name() != "text_match" || call.args.len() != 2 {
        return false;
    }
    parse_text_match_call(expr).is_some()
}

/// Rebuild the plan with the marker appended to the target scan and the
/// relevance `Sort` (when present) removed.
///
/// `remove_sort` guards against removing more than the one matching sort on
/// the path.
fn rewrite_plan(
    plan: LogicalPlan,
    found: &Detected,
    remove_sort: bool,
) -> Option<LogicalPlan> {
    // Ordered index execution requests scores, which enables the reader's
    // exact post-merge verification with the index's own analyzer header.
    // When the filter is only the same `text_match` that produced the search,
    // keep the verification in the scan and drop this redundant FilterExec.
    // Leaving it above the scan both verifies candidates twice and evaluates
    // them with the default 2-argument analyzer, which can drop rows when the
    // table uses another tokenizer (for example hyphenated query terms).
    if found.order_by
        && let LogicalPlan::Filter(filter) = &plan
        && is_exact_user_text_match(filter.predicate.as_ref())
        && parse_text_match_call(&filter.predicate)
            == Some((found.column.clone(), found.query.clone()))
    {
        return rewrite_plan((*filter.input).clone(), found, remove_sort);
    }
    if let LogicalPlan::TableScan(scan) = &plan
        && Arc::ptr_eq(&scan.source, &found.source)
    {
        let mut filters = scan.filters.clone();
        filters.push(marker_expr(
            &found.column,
            &found.query,
            found.top_k,
            found.order_by,
            found.force_exact,
        ));
        return Some(LogicalPlan::TableScan(TableScan {
            table_name: scan.table_name.clone(),
            source: Arc::clone(&scan.source),
            projection: scan.projection.clone(),
            projected_schema: Arc::clone(&scan.projected_schema),
            filters,
            fetch: scan.fetch,
            skip: scan.skip,
            statistics_requests: scan.statistics_requests.clone(),
        }));
    }
    if remove_sort
        && found.order_by
        && let LogicalPlan::Sort(sort) = &plan
        && sort_is_relevance_order(sort, found)
    {
        let input = rewrite_plan((*sort.input).clone(), found, false)?;
        // The optimizer can fold the SQL LIMIT into the relevance sort's
        // fetch.  Removing that sort must restore the row-count limit as a
        // Limit node: the index path already truncates to top_k, but the exact
        // BM25 fallback returns every match so residual filters can run before
        // LIMIT.  Without this node fallback would leak rows past the limit.
        return Some(match sort.fetch {
            Some(fetch) => LogicalPlan::Limit(datafusion::logical_expr::Limit {
                skip: None,
                fetch: Some(Box::new(Expr::Literal(
                    ScalarValue::Int64(Some(fetch as i64)),
                    None,
                ))),
                input: Arc::new(input),
            }),
            None => input,
        });
    }
    let mut changed = false;
    let rewritten = plan
        .map_children(|child| {
            let unchanged = child.clone();
            match rewrite_plan(child, found, remove_sort) {
                Some(rewritten) => {
                    changed = true;
                    Ok(Transformed::yes(rewritten))
                }
                None => Ok(Transformed::no(unchanged)),
            }
        })
        .ok()?;
    changed.then_some(rewritten.data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::expr::ScalarFunction;
    use datafusion::logical_expr::{BinaryExpr, Operator};

    fn search_match() -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            crate::udf::text_search_marker::text_match_udf(),
            vec![
                Expr::Column(datafusion::common::Column::new_unqualified("body")),
                Expr::Literal(ScalarValue::Utf8(Some("apple".to_string())), None),
            ],
        ))
    }

    fn key() -> (String, String) {
        ("body".to_string(), "apple".to_string())
    }

    fn partition_filter() -> Expr {
        Expr::BinaryExpr(BinaryExpr::new(
            Box::new(Expr::Column(datafusion::common::Column::new_unqualified(
                "dt",
            ))),
            Operator::Eq,
            Box::new(Expr::Literal(
                ScalarValue::Utf8(Some("2026-01-01".to_string())),
                None,
            )),
        ))
    }

    fn and_expr(left: Expr, right: Expr) -> Expr {
        Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::And,
            Box::new(right),
        ))
    }

    #[test]
    fn only_the_exact_search_match_is_not_residual() {
        assert!(!has_residual_predicates(
            &[search_match()],
            &[],
            &[],
            &key()
        ));
        assert!(!has_residual_predicates(&[], &[], &[], &key()));
    }

    #[test]
    fn any_other_conjunct_is_residual() {
        let extra = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(Expr::Column(datafusion::common::Column::new_unqualified(
                "id",
            ))),
            Operator::Gt,
            Box::new(Expr::Literal(ScalarValue::Int64(Some(3)), None)),
        ));
        assert!(has_residual_predicates(
            std::slice::from_ref(&extra),
            &[],
            &[],
            &key()
        ));
        let both = and_expr(search_match(), extra);
        assert!(has_residual_predicates(&[both], &[], &[], &key()));
        let pushed = and_expr(
            search_match(),
            Expr::Literal(ScalarValue::Boolean(Some(true)), None),
        );
        assert!(
            has_residual_predicates(&[pushed], &[], &[], &key()),
            "predicates already pushed into TableScan.filters are still residual"
        );
    }

    #[test]
    fn pushed_partition_filters_keep_the_index_path() {
        let dt = partition_filter();
        let partitions = vec!["dt".to_string()];
        let predicate = and_expr(search_match(), dt.clone());
        assert!(
            !has_residual_predicates(
                std::slice::from_ref(&predicate),
                std::slice::from_ref(&dt),
                &partitions,
                &key()
            ),
            "a pushed range-partition filter prunes files and is safe before top-k"
        );
        assert!(
            has_residual_predicates(
                std::slice::from_ref(&predicate),
                &[],
                &partitions,
                &key()
            ),
            "a partition filter that was not pushed cannot be assumed to prune"
        );
        assert!(
            has_residual_predicates(
                std::slice::from_ref(&predicate),
                std::slice::from_ref(&dt),
                &[],
                &key()
            ),
            "a pushed filter on a non-partition column is residual"
        );

        // A non-comparison partition expression may be ignored by the
        // provider's expression evaluation; it must stay residual.
        let negated = Expr::Not(Box::new(dt.clone()));
        let predicate = and_expr(search_match(), negated.clone());
        assert!(
            has_residual_predicates(
                std::slice::from_ref(&predicate),
                std::slice::from_ref(&negated),
                &partitions,
                &key()
            ),
            "only simple pushed partition comparisons keep the index path"
        );
    }
}
