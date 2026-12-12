// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Logical optimizer rule that rewrites
//! `ORDER BY <distance>(vec, q) LIMIT k` into a LakeSoul vector-index
//! search.
//!
//! The rule recognizes the pattern
//!
//! ```text
//! Limit(fetch=k)
//! └── Sort([array_distance(vec, q) ASC] | [inner_product(vec, q) DESC])
//!     └── [Projection / Filter]*
//!         └── TableScan
//! ```
//!
//! `inner_product` orders descending (the `IP` metric); pgvector spells it
//! as the *negative* inner product (`ORDER BY vec <#> q` ==
//! `-inner_product(vec, q) ASC`), which is the same ordering with the sign
//! outside and is accepted too.
//!
//! and appends an internal marker call to the `TableScan.filters` list.
//! The scan provider then switches the table read to the vector-index
//! candidate path while the physical `Sort` + `Limit` stay in place for the
//! exact re-rank of the (small) candidate set.  Any plan shape that does
//! not match — including `cosine_distance`, which the LakeSoul index does
//! not support — is left untouched and executes as a regular full scan.
use std::sync::Arc;

use downcast_rs::Downcast;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::DefaultTableSource;
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{Cast, Expr, LogicalPlan, Operator, Sort, TableScan};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use tracing::debug;

use crate::datasource::table_provider::LakeSoulTableProvider;
use crate::udf::vector_distance_handle::{
    handle_metric, handle_query, is_handle_distance_name, resolve_query_vector,
};
use crate::udf::vector_search_marker::{
    LakeSoulVectorSearchConfig, RerankMode, VectorColumnQuery, is_marker_expr,
    marker_expr, multi_marker_expr,
};
use crate::vector_index::{
    parse_vector_index_from_table_properties, vector_index_available,
};

/// Candidates per bucket in exact mode when the session does not say
/// otherwise (`top_k * this`); the historical value.
pub const DEFAULT_EXACT_OVERFETCH: usize = 10;

/// Logical optimizer rule for the vector-search pushdown (see module docs).
#[derive(Debug, Default)]
pub struct VectorSearchPushdownRule;

/// Detected vector-search specification extracted from a matching plan.
#[derive(Debug, Clone)]
pub(crate) struct VectorSearchSpec {
    /// Weighted distance terms in the order they appear in the sort key; a
    /// plain single-column search has exactly one term.
    pub columns: Vec<VectorSearchTerm>,
    /// `"L2"` or `"IP"` (shared by every term).
    pub metric: String,
    pub top_k: usize,
    /// Order by the index distance instead of the exact re-rank: the rule
    /// removes the distance `Sort` and the scan returns index-ordered rows.
    pub order_by: bool,
    /// Per-bucket candidate multiplier for the scan.
    pub overfetch: usize,
    /// True when nothing filters rows between the scan and the sort, so the
    /// scan may keep only the rows the sort will rank (and defer the payload
    /// columns of the rest).
    pub narrow: bool,
    /// The matched sort key; used to drop exactly that `Sort` node.
    pub sort_key: Expr,
    /// Ascending flag of the matched `Sort` expression.  It is the canonical
    /// direction (`L2` ascending / `IP` descending) unless the sort key is a
    /// negated inner product, which ranks in the canonical order while the
    /// expression sorts ascending.
    pub plan_sort_asc: bool,
    /// Predicate of the `Filter` node(s) between the scan and the sort, when
    /// the plan has any.  The scan evaluates it on its candidates so it can
    /// widen the probe until it found enough matching rows.
    pub filter: Option<Expr>,
}

/// One weighted column of a detected vector search.
#[derive(Debug, Clone)]
pub(crate) struct VectorSearchTerm {
    pub column: String,
    pub query: Vec<f32>,
    pub weight: f32,
}

impl OptimizerRule for VectorSearchPushdownRule {
    fn name(&self) -> &str {
        "lakesoul_vector_search_pushdown"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let started = std::time::Instant::now();
        let (index_only, exact_overfetch) = match config
            .options()
            .extensions
            .get::<LakeSoulVectorSearchConfig>()
        {
            Some(options) => (
                options.rerank_mode() == RerankMode::Index,
                std::env::var("LAKESOUL_VECTOR_EXACT_OVERFETCH")
                    .ok()
                    .and_then(|value| value.trim().parse::<usize>().ok())
                    .filter(|value| *value > 0)
                    .unwrap_or(options.exact_overfetch)
                    .max(1),
            ),
            None => (false, DEFAULT_EXACT_OVERFETCH),
        };
        let result = match detect(&plan, index_only, exact_overfetch) {
            Some((spec, target)) => {
                // Index-only ordering drops the distance sort, and the index
                // plan describes published files only: while the connection's
                // block has staged rows for this table, leave the plan alone so
                // the exact scan answers (it sees them, ordered).
                if let LogicalPlan::TableScan(scan) = target.as_ref()
                    && (crate::write_mode::table_source_has_staged_writes(&scan.source)
                        || crate::write_mode::table_source_is_pinned_read(&scan.source))
                {
                    return Ok(Transformed::no(plan));
                }
                let rewritten = rewrite_chain(plan, &spec, &target, true)
                    .expect("matching plan must be rewritable");
                Ok(Transformed::yes(rewritten))
            }
            None => Ok(Transformed::no(plan)),
        };
        if profile {
            debug!(
                elapsed_us = started.elapsed().as_micros() as u64,
                matched = result.as_ref().is_ok_and(|t| t.transformed),
                "vector search pushdown rule"
            );
        }
        result
    }
}

/// Match the `Limit → Sort(distance) → [Projection/Filter]* → TableScan`
/// pattern.  Returns the spec and the `Arc` of the target `TableScan` (the
/// same Arc stored inside the plan tree).
fn detect(
    plan: &LogicalPlan,
    index_only: bool,
    exact_overfetch: usize,
) -> Option<(VectorSearchSpec, Arc<LogicalPlan>)> {
    let (limit_fetch, sort) = match plan {
        LogicalPlan::Limit(limit) => match limit.input.as_ref() {
            LogicalPlan::Sort(sort) => (limit.fetch.as_deref(), sort),
            _ => return None,
        },
        // The optimizer may merge the LIMIT into the Sort node as a fetch and
        // keep the projection that selects the output columns above it.
        LogicalPlan::Projection(projection) => match projection.input.as_ref() {
            LogicalPlan::Sort(sort) => (None, sort),
            _ => return None,
        },
        _ => return None,
    };
    // An OFFSET changes which slice of the ordered rows the plan returns.
    // The marker only describes the candidate window (top_k rows), and the
    // index-only path drops the sort/limit above the scan, so rewriting here
    // would silently return the first `fetch` rows instead of the offset
    // slice. Leave OFFSET plans to the regular exact scan.
    if let LogicalPlan::Limit(limit) = plan
        && limit
            .skip
            .as_ref()
            .is_some_and(|skip| !matches!(fetch_value(Some(skip)), Some(0)))
    {
        return None;
    }
    let top_k = sort.fetch.or_else(|| fetch_value(limit_fetch))?;
    if top_k == 0 {
        return None;
    }
    if sort.expr.len() != 1 {
        return None;
    }
    let sort_expr = &sort.expr[0];
    // The sort key is either a single distance call (one column) or a
    // weighted sum of distance calls (several columns fused into one
    // ranking).
    let sort_key = sort_expr.expr.clone();
    let mut raw_terms = Vec::new();
    collect_terms(&sort_key, 1.0, &mut raw_terms)?;
    if raw_terms.is_empty() {
        return None;
    }
    let metric = terms_metric(&raw_terms)?;
    // Canonical order: L2 sorts ascending by distance, IP descending by dot
    // product.  pgvector's `<#>` operator is the negative inner product
    // (`ORDER BY vec <#> q` == `-inner_product(vec, q) ASC`): the same
    // ordering with the sign outside, so accept that spelling too and carry
    // the positive weight into the marker.
    let canonical_asc = metric == "L2";
    // pgvector's `<#>` is the negated inner product (`ORDER BY vec <#> q` ==
    // `-inner_product(vec, q) ASC`).  A weighted sum of them is the same
    // ordering with the sign outside, so a multi-term negated fusion is
    // accepted too; the positive magnitude becomes the fusion weight.
    let negated_ip = metric == "IP"
        && sort_expr.asc
        && raw_terms.iter().all(|(_, weight)| *weight < 0.0);
    if sort_expr.asc != canonical_asc && !negated_ip {
        return None;
    }

    let mut current = Arc::clone(&sort.input);
    let mut saw_filter = false;
    let mut filter_predicate: Option<Expr> = None;
    loop {
        match current.as_ref() {
            LogicalPlan::Projection(projection) => {
                current = Arc::clone(&projection.input);
            }
            LogicalPlan::Filter(filter) => {
                saw_filter = true;
                filter_predicate = Some(match filter_predicate {
                    Some(previous) => {
                        Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(
                            Box::new(previous),
                            datafusion::logical_expr::Operator::And,
                            Box::new(filter.predicate.clone()),
                        ))
                    }
                    None => filter.predicate.clone(),
                });
                current = Arc::clone(&filter.input);
            }
            LogicalPlan::TableScan(ts) => {
                if ts.filters.iter().any(is_marker_expr) {
                    return None;
                }
                // A declaration can outlive its index (drop with
                // keep_declaration=true).  Do not rewrite to an index-only
                // plan until a rebuild/redeclare marks the index available.
                // The availability cache is keyed by `table_id`: a PostgreSQL
                // scan name is `schema.table`, not `namespace.table`, so the
                // same name may exist in several schemas.
                let table_id = datafusion::datasource::source_as_provider(&ts.source)
                    .ok()
                    .and_then(|provider| {
                        let provider: &dyn std::any::Any = provider.as_ref();
                        provider
                            .downcast_ref::<LakeSoulTableProvider>()
                            .map(|provider| provider.table_info().table_id.clone())
                    });
                if table_id
                    .as_deref()
                    .is_some_and(crate::vector_index::is_vector_index_unavailable)
                {
                    return None;
                }
                // Every term must be a distance call on a vector column of
                // this scan; the terms carry their weights into the marker.
                let mut columns = Vec::with_capacity(raw_terms.len());
                for (expr, weight) in &raw_terms {
                    let (column, query) = extract_distance_args(expr, ts)?;
                    // A negated inner product ranks by the dot product itself,
                    // so the marker carries the positive weight and the index
                    // ordering (IP descending) matches the plan's order.
                    let weight = if negated_ip { weight.abs() } else { *weight };
                    columns.push(VectorSearchTerm {
                        column,
                        query,
                        weight,
                    });
                }
                // Without a usable index the provider falls back to the
                // regular merge-on-read scan, which has no ordering.  Keep
                // the exact sort in that case.
                if !table_has_vector_index(ts, &columns, metric) {
                    debug!(
                        table = %ts.table_name,
                        metric,
                        "no usable vector index; keeping the exact distance sort"
                    );
                    return None;
                }
                // Index-only ordering is safe while the distances are used
                // only as the sort key: the scan then returns rows ordered
                // by the (fused) index distance and the vector columns drop
                // out of the projection.  (L2 only for now — the IP
                // estimator is not directly comparable with
                // `inner_product`.)
                // Index-only ordering is available for both metrics: the scan
                // returns rows ordered by the index distance (L2 ascending,
                // IP descending), which is exactly the plan's order.
                let order_by = index_only
                    && (metric == "L2" || metric == "IP")
                    && distance_calls(plan) == columns.len();
                // Index-only ordering needs each bucket's top-k only (a
                // globally top-k row is within its own bucket's top-k), so the
                // per-bucket candidate count shrinks by the over-fetch factor.
                // A filter between the scan and the sort can drop candidates,
                // so it keeps the exact-mode margin; the exact re-rank itself
                // needs the margin for the sort above the scan.
                let overfetch = if order_by && !saw_filter {
                    2
                } else {
                    exact_overfetch
                };
                // A filter above the scan can drop rows the scan kept, so
                // the scan cannot reduce its result to the sort's top-k and
                // must read every candidate's payload.
                let narrow = !saw_filter;
                return Some((
                    VectorSearchSpec {
                        columns,
                        metric: metric.to_string(),
                        top_k,
                        order_by,
                        overfetch,
                        narrow,
                        sort_key,
                        plan_sort_asc: sort_expr.asc,
                        filter: filter_predicate,
                    },
                    current,
                ));
            }
            _ => return None,
        }
    }
}

/// Whether every searched column has a declared, available vector index with
/// the requested metric.
///
/// The planner must not remove the exact distance sort for a table without a
/// usable index: the provider would fall back to a regular scan, and that
/// scan does not promise the index's order.  In particular a
/// `index_maintenance=deferred` declaration starts unavailable until the
/// background runner has built its shards.
fn table_has_vector_index(
    scan: &TableScan,
    columns: &[VectorSearchTerm],
    metric: &str,
) -> bool {
    let Some(source) = scan.source.downcast_ref::<DefaultTableSource>() else {
        // Unit tests and other sources do not carry LakeSoul properties; keep
        // the rule's historical behaviour for them.
        return true;
    };
    let Some(provider) = source
        .table_provider
        .downcast_ref::<LakeSoulTableProvider>()
    else {
        return true;
    };
    let info = provider.table_info();
    if provider.primary_key_columns().is_empty()
        || !vector_index_available(&info.properties)
    {
        return false;
    }
    // CDC tables keep merge-on-read semantics: verified vector maintenance
    // refuses to publish for them, so an index-only ordered scan could ask for
    // shards that never exist. Keep the exact distance sort (and the regular
    // MOR scan) instead of rewriting the plan.
    if let Ok(properties) =
        serde_json::from_str::<serde_json::Value>(&info.properties)
    {
        let cdc = properties
            .get("use_cdc")
            .is_some_and(|value| match value {
                serde_json::Value::Bool(value) => *value,
                serde_json::Value::String(value) => value == "true",
                _ => false,
            });
        let change_column = properties
            .get("lakesoul_cdc_change_column")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|column| !column.is_empty());
        // An inline (non-worker-owned) CDC table still builds its index in the
        // write call, and the candidate path drops tombstones. Only the
        // worker-owned shapes refuse to publish for CDC tables, so only those
        // must keep the exact sort.
        let worker_owned = properties
            .get("vector_index_maintenance")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|mode| mode.eq_ignore_ascii_case("deferred"))
            || crate::vector_maintenance::balanced_policy_enabled(&info.properties);
        if (cdc || change_column) && worker_owned {
            return false;
        }
    }
    let Ok(configs) = parse_vector_index_from_table_properties(&info.properties) else {
        return false;
    };
    columns.iter().all(|term| {
        configs.iter().any(|config| {
            config.column == term.column
                && vector_metric_matches(&config.params.metric, metric)
        })
    })
}

fn vector_metric_matches(configured: &str, requested: &str) -> bool {
    let configured = configured.to_ascii_uppercase();
    let configured = if configured == "INNERPRODUCT" {
        "IP"
    } else {
        configured.as_str()
    };
    configured == requested.to_ascii_uppercase()
}

/// Evaluate a literal `LIMIT` fetch expression to a usize.
fn fetch_value(fetch: Option<&Expr>) -> Option<usize> {
    match fetch? {
        Expr::Literal(ScalarValue::Int64(Some(v)), _) => Some((*v).max(0) as usize),
        Expr::Literal(ScalarValue::UInt64(Some(v)), _) => Some(*v as usize),
        Expr::Literal(ScalarValue::UInt32(Some(v)), _) => Some(*v as usize),
        Expr::Literal(ScalarValue::Int32(Some(v)), _) => Some((*v).max(0) as usize),
        _ => None,
    }
}

/// The distance metric implied by a function call, or None for functions
/// the LakeSoul index cannot serve (e.g. `cosine_distance`).
fn distance_metric(expr: &Expr) -> Option<&'static str> {
    let call = as_scalar_function(unwrap_cast(expr))?;
    if let Some(metric) = handle_metric(call) {
        return Some(metric);
    }
    match call.func.name() {
        "array_distance" => Some("L2"),
        "inner_product" | "dot_product" => Some("IP"),
        _ => None,
    }
}

fn as_scalar_function(expr: &Expr) -> Option<&ScalarFunction> {
    match expr {
        Expr::ScalarFunction(call) => Some(call),
        _ => None,
    }
}

/// Collect the terms of a weighted distance sum (`w1*d1 + w2*d2 - ...`).
/// Every term is stored with its signed weight; the caller validates that
/// each term is a distance call.
/// Push one weighted distance term, unwrapping a nested negation (pgvector's
/// `<#>` is `-inner_product(..)`, and `0.7 * -(vec <#> q)` must become the
/// positive magnitude 0.7 on the inner-product term).
fn push_term(
    expr: &Expr,
    weight: f32,
    sign: f32,
    terms: &mut Vec<(Expr, f32)>,
) -> Option<()> {
    let weight = sign * weight;
    match unwrap_cast(expr) {
        Expr::Negative(inner) => {
            terms.push((unwrap_cast(inner).clone(), -weight));
            Some(())
        }
        other => {
            terms.push((other.clone(), weight));
            Some(())
        }
    }
}

fn collect_terms(expr: &Expr, sign: f32, terms: &mut Vec<(Expr, f32)>) -> Option<()> {
    match unwrap_cast(expr) {
        // pgvector's `<#>` is planned as `-inner_product(vec, q)`; the sign
        // belongs to the ordering, not to the term.
        Expr::Negative(inner) => collect_terms(inner, -sign, terms),
        Expr::BinaryExpr(binary) => match binary.op {
            Operator::Plus => {
                collect_terms(&binary.left, sign, terms)?;
                collect_terms(&binary.right, sign, terms)
            }
            Operator::Minus => {
                collect_terms(&binary.left, sign, terms)?;
                collect_terms(&binary.right, -sign, terms)
            }
            Operator::Multiply => {
                if let Some(weight) = numeric_literal(&binary.left) {
                    push_term(&binary.right, weight, sign, terms)
                } else if let Some(weight) = numeric_literal(&binary.right) {
                    push_term(&binary.left, weight, sign, terms)
                } else {
                    None
                }
            }
            _ => None,
        },
        other => {
            terms.push((other.clone(), sign));
            Some(())
        }
    }
}

/// The metric shared by every term, or None when a term is not a distance
/// call or the terms disagree.
fn terms_metric(terms: &[(Expr, f32)]) -> Option<&'static str> {
    let mut metric: Option<&'static str> = None;
    for (expr, _) in terms {
        let current = distance_metric(expr)?;
        match metric {
            None => metric = Some(current),
            Some(previous) if previous == current => {}
            Some(_) => return None,
        }
    }
    metric
}

/// A numeric literal coefficient of a distance term.
fn numeric_literal(expr: &Expr) -> Option<f32> {
    match unwrap_cast(expr) {
        Expr::Literal(value, _) => match value {
            ScalarValue::Float64(Some(v)) => Some(*v as f32),
            ScalarValue::Float32(Some(v)) => Some(*v),
            ScalarValue::Int64(Some(v)) => Some(*v as f32),
            ScalarValue::Int32(Some(v)) => Some(*v as f32),
            ScalarValue::UInt64(Some(v)) => Some(*v as f32),
            ScalarValue::UInt32(Some(v)) => Some(*v as f32),
            // SQL decimal literals (e.g. `0.7 * array_distance(...)`) are
            // planned as exact decimals in some DataFusion versions.
            ScalarValue::Decimal128(Some(value), _, scale) => {
                let divisor = 10f64.powi(*scale as i32);
                Some(*value as f64 as f32 / divisor as f32)
            }
            _ => None,
        },
        _ => None,
    }
}

/// Extract (vector column name, query vector) from the distance call args,
/// validating the column type against the scan schema.
fn extract_distance_args(expr: &Expr, ts: &TableScan) -> Option<(String, Vec<f32>)> {
    let call = as_scalar_function(unwrap_cast(expr))?;
    // A handle call carries its query vector in the process registry; a
    // literal call carries it inline.
    let (column_expr, query) = if let Some(handle) = handle_query(call) {
        let query = resolve_query_vector(handle)?;
        (unwrap_cast(&call.args[0]), query.as_ref().clone())
    } else {
        if call.args.len() != 2 {
            return None;
        }
        (
            unwrap_cast(&call.args[0]),
            extract_query(unwrap_cast(&call.args[1]))?,
        )
    };
    let col = match column_expr {
        Expr::Column(col) => col,
        _ => return None,
    };
    if !ts
        .projected_schema
        .field_with_unqualified_name(&col.name)
        .is_ok()
    {
        return None;
    }
    let field = ts
        .projected_schema
        .field_with_unqualified_name(&col.name)
        .ok()?;
    if !is_vector_type(field.data_type()) {
        return None;
    }
    if query.is_empty() {
        return None;
    }
    Some((col.name.clone(), query))
}

/// True for list-of-numbers types accepted by the vector index.
fn is_vector_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) => matches!(
            field.data_type(),
            DataType::Float16 | DataType::Float32 | DataType::Float64
        ),
        DataType::FixedSizeList(field, _) => matches!(
            field.data_type(),
            DataType::Float16 | DataType::Float32 | DataType::Float64
        ),
        _ => false,
    }
}

/// Extract the query vector from a constant expression: a `make_array(...)`
/// call of numeric literals, or a list/fixed-size-list literal.
fn extract_query(expr: &Expr) -> Option<Vec<f32>> {
    match expr {
        Expr::ScalarFunction(call) if call.func.name() == "make_array" => call
            .args
            .iter()
            .map(|arg| match arg {
                Expr::Literal(ScalarValue::Float32(Some(v)), _) => Some(*v),
                Expr::Literal(ScalarValue::Float64(Some(v)), _) => Some(*v as f32),
                Expr::Literal(ScalarValue::Int64(Some(v)), _) => Some(*v as f32),
                Expr::Literal(ScalarValue::Int32(Some(v)), _) => Some(*v as f32),
                _ => None,
            })
            .collect(),
        Expr::Literal(ScalarValue::List(array), _) => {
            let array = array.as_ref();
            let values = array.value(0);
            match values.data_type() {
                DataType::Float64 => {
                    let values = values
                        .as_any()
                        .downcast_ref::<arrow::array::Float64Array>()?;
                    Some(
                        values
                            .iter()
                            .map(|v| v.map(|v| v as f32).unwrap_or_default())
                            .collect(),
                    )
                }
                DataType::Float32 => {
                    let values = values
                        .as_any()
                        .downcast_ref::<arrow::array::Float32Array>()?;
                    Some(values.iter().map(|v| v.unwrap_or_default()).collect())
                }
                _ => None,
            }
        }
        Expr::Literal(ScalarValue::FixedSizeList(array), _) => {
            let array = array.as_ref();
            let values = array.value(0);
            match values.data_type() {
                DataType::Float64 => {
                    let values = values
                        .as_any()
                        .downcast_ref::<arrow::array::Float64Array>()?;
                    Some(
                        values
                            .iter()
                            .map(|v| v.map(|v| v as f32).unwrap_or_default())
                            .collect(),
                    )
                }
                DataType::Float32 => {
                    let values = values
                        .as_any()
                        .downcast_ref::<arrow::array::Float32Array>()?;
                    Some(values.iter().map(|v| v.unwrap_or_default()).collect())
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// Strip surrounding `Cast` / `Alias` wrappers.
fn unwrap_cast(expr: &Expr) -> &Expr {
    let mut current = expr;
    loop {
        current = match current {
            Expr::Cast(cast) => {
                let Cast { expr, .. } = cast;
                expr
            }
            Expr::Alias(alias) => &alias.expr,
            other => return other,
        };
    }
}

/// Rebuild the plan chain with the marker appended to the target scan.
///
/// Rebuilds every node between the root and the target `TableScan` via the
/// `TreeNode` machinery (the node structs are non-exhaustive); the target
/// scan gets the marker filter appended.
fn rewrite_chain(
    plan: LogicalPlan,
    spec: &VectorSearchSpec,
    target: &Arc<LogicalPlan>,
    remove_sort: bool,
) -> Option<LogicalPlan> {
    if let LogicalPlan::TableScan(ts) = &plan
        && let LogicalPlan::TableScan(target_ts) = target.as_ref()
        && Arc::ptr_eq(&ts.source, &target_ts.source)
    {
        return Some(rewrite_scan(&plan, spec));
    }
    // Index-only ordering: drop the distance sort.  When the optimizer had
    // folded the SQL `LIMIT` into the sort's fetch, put it back as a `Limit`
    // node so the row count still shrinks.
    if remove_sort
        && spec.order_by
        && let LogicalPlan::Sort(sort) = &plan
        && sort_matches_spec(sort, spec)
    {
        // Keep descending so the scan itself still gets the marker.
        let input = rewrite_chain((*sort.input).clone(), spec, target, false)?;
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
            match rewrite_chain(child, spec, target, remove_sort) {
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

/// True when `sort` is the distance sort this rule matched.
fn sort_matches_spec(sort: &Sort, spec: &VectorSearchSpec) -> bool {
    if sort.expr.len() != 1 {
        return false;
    }
    let sort_expr = &sort.expr[0];
    sort_expr.asc == spec.plan_sort_asc && sort_expr.expr == spec.sort_key
}

/// Number of `array_distance`/`inner_product` calls on the matched path,
/// including projections below the sort (a projected distance must keep the
/// exact plan).
fn distance_calls(plan: &LogicalPlan) -> usize {
    use datafusion::common::tree_node::TreeNodeRecursion;

    let mut count = 0usize;
    plan.apply(&mut |node: &LogicalPlan| {
        let exprs: &[Expr] = match node {
            LogicalPlan::Projection(projection) => &projection.expr,
            LogicalPlan::Sort(sort) => {
                for sort_expr in &sort.expr {
                    count += count_distance_calls(&sort_expr.expr);
                }
                return Ok(TreeNodeRecursion::Continue);
            }
            _ => return Ok(TreeNodeRecursion::Continue),
        };
        count += exprs.iter().map(count_distance_calls).sum::<usize>();
        Ok(TreeNodeRecursion::Continue)
    })
    .ok();
    count
}

/// Count the `array_distance`/`inner_product` calls inside one expression
/// (a weighted sum in the sort key contains one call per term).
fn count_distance_calls(expr: &Expr) -> usize {
    use datafusion::common::tree_node::TreeNodeRecursion;

    let mut count = 0usize;
    let _ = expr.apply(&mut |node: &Expr| {
        // Count the call nodes themselves: `distance_metric` unwraps
        // aliases/casts, so using it here would count a wrapped call twice.
        if let Expr::ScalarFunction(call) = node
            && (matches!(
                call.func.name(),
                "array_distance" | "inner_product" | "dot_product"
            ) || is_handle_distance_name(call.func.name()))
        {
            count += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    });
    count
}

/// Append the marker filter to a TableScan, preserving everything else.
fn rewrite_scan(scan: &LogicalPlan, spec: &VectorSearchSpec) -> LogicalPlan {
    let LogicalPlan::TableScan(ts) = scan else {
        unreachable!("target must be a TableScan")
    };
    let mut filters = ts.filters.clone();
    let marker = if let [term] = spec.columns.as_slice() {
        marker_expr(
            &term.column,
            &term.query,
            spec.top_k,
            &spec.metric,
            spec.order_by,
            spec.overfetch,
            spec.narrow,
            spec.filter.as_ref(),
        )
    } else {
        // Several columns travel as one JSON payload; the reader intersects
        // the candidate sets and fuses the distances for index-only
        // ordering.
        let columns = spec
            .columns
            .iter()
            .map(|term| VectorColumnQuery {
                column: term.column.clone(),
                query_csv: term
                    .query
                    .iter()
                    .map(|value| value.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
                metric: spec.metric.clone(),
                weight: term.weight,
            })
            .collect::<Vec<_>>();
        multi_marker_expr(
            &columns,
            spec.top_k,
            spec.order_by,
            spec.overfetch,
            spec.narrow,
            spec.filter.as_ref(),
        )
    };
    filters.push(marker);
    LogicalPlan::TableScan(TableScan {
        table_name: ts.table_name.clone(),
        source: Arc::clone(&ts.source),
        projection: ts.projection.clone(),
        projected_schema: ts.projected_schema.clone(),
        filters,
        fetch: ts.fetch,
        skip: ts.skip,
        statistics_requests: ts.statistics_requests.clone(),
    })
}
