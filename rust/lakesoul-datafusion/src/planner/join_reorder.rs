// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Cardinality-based ordering for inner-join trees.
//!
//! DataFusion turns comma-separated `FROM` lists into inner joins in source
//! order (`EliminateCrossJoin` only guarantees that adjacent inputs share a
//! key).  A selective dimension joined through another dimension can end up
//! last, so a large fact table is scanned, shuffled and joined against an
//! unfiltered dimension before the selective predicate removes most of its
//! rows.
//!
//! This rule estimates each leaf's compressed byte size (projected columns and
//! filter selectivity included) and greedily grows the join from the smallest
//! leaf, always adding the smallest currently joinable leaf.  Only plain
//! inner equi-joins with matching null equality are flattened and rebuilt;
//! outer, semi/anti, cross joins and filtered joins keep their original shape.
//! A final projection preserves the original output schema field order.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, Constraint, DFSchema, Result as DFResult};
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::{
    Aggregate, BinaryExpr, Expr, Filter, Join, JoinType, LogicalPlan, Operator,
    Projection, SubqueryAlias,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use crate::datasource::table_provider::LakeSoulTableProvider;

#[derive(Debug, Default)]
pub struct JoinReorderRule;

impl OptimizerRule for JoinReorderRule {
    fn name(&self) -> &str {
        "lakesoul_join_reorder"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        // IVM analyzes the original statement shape; do not disturb it.
        if ivm_session_enabled(config) {
            return Ok(Transformed::no(plan));
        }
        let LogicalPlan::Join(root) = &plan else {
            return Ok(Transformed::no(plan));
        };
        if !is_reorderable_join(root) {
            return Ok(Transformed::no(plan));
        }
        let Some(reordered) = reorder_join_tree(root, plan.schema().clone())? else {
            return Ok(Transformed::no(plan));
        };
        Ok(Transformed::yes(reordered))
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

fn is_reorderable_join(join: &Join) -> bool {
    join.join_type == JoinType::Inner
        && !join.null_aware
        && join.filter.is_none()
        && !join.on.is_empty()
}

fn same_join_style(join: &Join, root: &Join) -> bool {
    is_reorderable_join(join)
        && join.null_equality == root.null_equality
        && join.join_constraint == root.join_constraint
}

/// Flatten an inner-join region through column-only projections.
///
/// Returns whether a join was flattened.  Projections over a join are
/// discarded because the rebuilt region projects back to the original schema
/// at the end; projections over non-join leaves are kept intact as leaves.
fn flatten_region(
    plan: &LogicalPlan,
    root: &Join,
    leaves: &mut Vec<LogicalPlan>,
    predicates: &mut Vec<(Expr, Expr)>,
) -> bool {
    match plan {
        LogicalPlan::Join(join) if same_join_style(join, root) => {
            flatten_region(&join.left, root, leaves, predicates);
            flatten_region(&join.right, root, leaves, predicates);
            predicates.extend(join.on.iter().cloned());
            true
        }
        LogicalPlan::Projection(projection)
            if projection
                .expr
                .iter()
                .all(|expr| matches!(expr, Expr::Column(_))) =>
        {
            let mut inner_leaves = Vec::new();
            let mut inner_predicates = Vec::new();
            if flatten_region(
                &projection.input,
                root,
                &mut inner_leaves,
                &mut inner_predicates,
            ) {
                leaves.extend(inner_leaves);
                predicates.extend(inner_predicates);
                true
            } else {
                leaves.push(plan.clone());
                false
            }
        }
        _ => {
            leaves.push(plan.clone());
            false
        }
    }
}

#[derive(Debug)]
struct Predicate {
    left_leaf: usize,
    left_expr: Expr,
    right_leaf: usize,
    right_expr: Expr,
}

fn reorder_join_tree(
    root: &Join,
    original_schema: Arc<DFSchema>,
) -> DFResult<Option<LogicalPlan>> {
    let mut leaves = Vec::new();
    let mut raw_predicates = Vec::new();
    flatten_region(
        &LogicalPlan::Join(root.clone()),
        root,
        &mut leaves,
        &mut raw_predicates,
    );
    if leaves.len() < 2 {
        return Ok(None);
    }

    let mut leaf_sizes = Vec::with_capacity(leaves.len());
    for leaf in &leaves {
        let Some(bytes) = estimate_logical_bytes(leaf, 0) else {
            return Ok(None);
        };
        if bytes == 0 {
            return Ok(None);
        }
        leaf_sizes.push(bytes);
    }

    let mut predicates = Vec::with_capacity(raw_predicates.len());
    for (left_expr, right_expr) in raw_predicates {
        let Some(left_leaf) = find_leaf(&left_expr, &leaves) else {
            return Ok(None);
        };
        let Some(right_leaf) = find_leaf(&right_expr, &leaves) else {
            return Ok(None);
        };
        if left_leaf == right_leaf {
            return Ok(None);
        }
        // Only reorder across equi-join edges that have a unique key on at
        // least one side.  A predicate between two non-key columns (for
        // example TPC-H Q05's nation-key equality between supplier and
        // customer) can form a many-to-many intermediate result if pulled
        // ahead of the selective key chain; leave such plans in their
        // original order.
        let Expr::Column(left_column) = strip_alias(&left_expr) else {
            return Ok(None);
        };
        let Expr::Column(right_column) = strip_alias(&right_expr) else {
            return Ok(None);
        };
        if !leaf_unique_on(&leaves[left_leaf], left_column)
            && !leaf_unique_on(&leaves[right_leaf], right_column)
        {
            return Ok(None);
        }
        predicates.push(Predicate {
            left_leaf,
            left_expr,
            right_leaf,
            right_expr,
        });
    }

    // Greedy order: start from the smallest leaf and repeatedly add the
    // smallest leaf that has a join predicate to the current tree.
    let mut included = vec![false; leaves.len()];
    let start = leaf_sizes
        .iter()
        .enumerate()
        .min_by_key(|(idx, bytes)| (**bytes, *idx))
        .map(|(idx, _)| idx)
        .unwrap();
    included[start] = true;
    let mut order = vec![start];
    let mut used_predicates = vec![false; predicates.len()];
    let mut current = leaves[start].clone();

    while order.len() < leaves.len() {
        let mut candidate: Option<(usize, usize)> = None;
        for leaf_idx in 0..leaves.len() {
            if included[leaf_idx] {
                continue;
            }
            let joinable = predicates.iter().enumerate().any(|(pred_idx, pred)| {
                if used_predicates[pred_idx] {
                    return false;
                }
                (pred.left_leaf == leaf_idx && included[pred.right_leaf])
                    || (pred.right_leaf == leaf_idx && included[pred.left_leaf])
            });
            if !joinable {
                continue;
            }
            let key = (leaf_sizes[leaf_idx], leaf_idx);
            if candidate.is_none_or(|best| key < best) {
                candidate = Some(key);
            }
        }
        let Some((_, leaf_idx)) = candidate else {
            // Disconnected join graph (for example a cross join): leave it.
            return Ok(None);
        };

        let mut on = Vec::new();
        for (pred_idx, pred) in predicates.iter().enumerate() {
            if used_predicates[pred_idx] {
                continue;
            }
            if pred.left_leaf == leaf_idx && included[pred.right_leaf] {
                on.push((pred.right_expr.clone(), pred.left_expr.clone()));
                used_predicates[pred_idx] = true;
            } else if pred.right_leaf == leaf_idx && included[pred.left_leaf] {
                on.push((pred.left_expr.clone(), pred.right_expr.clone()));
                used_predicates[pred_idx] = true;
            }
        }
        if on.is_empty() {
            return Ok(None);
        }
        let new_join = Join::try_new(
            Arc::new(current),
            Arc::new(leaves[leaf_idx].clone()),
            on,
            None,
            JoinType::Inner,
            root.join_constraint,
            root.null_equality,
            false,
        )?;
        current = LogicalPlan::Join(new_join);
        included[leaf_idx] = true;
        order.push(leaf_idx);
    }

    if order
        .iter()
        .enumerate()
        .all(|(position, idx)| position == *idx)
    {
        return Ok(None);
    }
    if used_predicates.iter().any(|used| !used) {
        return Ok(None);
    }

    let new_schema = current.schema().clone();
    if schema_matches(&new_schema, &original_schema) {
        return Ok(Some(current));
    }
    let mut exprs = Vec::with_capacity(original_schema.fields().len());
    for index in 0..original_schema.fields().len() {
        let (qualifier, field) = original_schema.qualified_field(index);
        let column = Column::new(qualifier.cloned(), field.name());
        if !new_schema.has_column(&column) {
            return Ok(None);
        }
        exprs.push(Expr::Column(column));
    }
    let projection = Projection::try_new_with_schema(
        exprs,
        Arc::new(current),
        Arc::clone(&original_schema),
    )?;
    Ok(Some(LogicalPlan::Projection(projection)))
}

fn schema_matches(left: &DFSchema, right: &DFSchema) -> bool {
    left.fields().len() == right.fields().len()
        && (0..left.fields().len()).all(|index| {
            let (left_qualifier, left_field) = left.qualified_field(index);
            let (right_qualifier, right_field) = right.qualified_field(index);
            left_qualifier == right_qualifier && left_field == right_field
        })
}

fn strip_alias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(alias) => strip_alias(&alias.expr),
        _ => expr,
    }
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

fn leaf_unique_on(plan: &LogicalPlan, key: &Column) -> bool {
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
            leaf_unique_on(&projection.input, &inner)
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
            leaf_unique_on(input, &inner)
        }
        LogicalPlan::Filter(Filter { input, .. }) => {
            let Some(inner) = resolve_column(input.schema(), key) else {
                return false;
            };
            leaf_unique_on(input, &inner)
        }
        LogicalPlan::TableScan(scan) => {
            let Some(column) = resolve_column(&scan.projected_schema, key) else {
                return false;
            };
            let Ok(provider) = source_as_provider(&scan.source) else {
                return false;
            };
            if let Some(provider) = provider.downcast_ref::<LakeSoulTableProvider>()
                && provider.primary_keys.len() == 1
                && provider.primary_keys[0] == column.name
                && provider
                    .range_partitions
                    .iter()
                    .all(|partition| partition == &column.name)
            {
                return true;
            }
            let Ok(field_index) = provider.schema().index_of(column.name()) else {
                return false;
            };
            provider
                .constraints()
                .is_some_and(|constraints| unique_on_column(constraints, field_index))
        }
        _ => false,
    }
}

fn unique_on_column(
    constraints: &datafusion::common::Constraints,
    column: usize,
) -> bool {
    constraints.iter().any(|constraint| {
        let indices = match constraint {
            Constraint::PrimaryKey(indices) | Constraint::Unique(indices) => indices,
        };
        indices.len() == 1 && indices[0] == column
    })
}

fn find_leaf(expr: &Expr, leaves: &[LogicalPlan]) -> Option<usize> {
    let columns: Vec<&Column> = expr.column_refs().into_iter().collect();
    if columns.is_empty() {
        return None;
    }
    let mut found = None;
    for (index, leaf) in leaves.iter().enumerate() {
        if columns
            .iter()
            .all(|column| leaf.schema().has_column(column))
        {
            if found.is_some() {
                return None;
            }
            found = Some(index);
        }
    }
    found
}

fn estimated_type_width(data_type: &DataType) -> usize {
    use DataType::*;
    match data_type {
        Boolean | Int8 | UInt8 => 1,
        Int16 | UInt16 => 2,
        Int32 | UInt32 | Float32 | Date32 | Time32(_) => 4,
        Int64 | UInt64 | Float64 | Date64 | Time64(_) | Timestamp(_, _) | Duration(_) => {
            8
        }
        Decimal128(_, _) => 16,
        Decimal256(_, _) => 32,
        Utf8 | LargeUtf8 | Binary | LargeBinary | Utf8View | BinaryView => 20,
        Interval(_) => 16,
        FixedSizeBinary(size) => (*size).max(1) as usize,
        _ => 16,
    }
}

fn schema_width(schema: &Schema) -> usize {
    schema
        .fields()
        .iter()
        .map(|field| estimated_type_width(field.data_type()))
        .sum::<usize>()
        .max(1)
}

fn dfschema_width(schema: &DFSchema) -> usize {
    schema
        .fields()
        .iter()
        .map(|field| estimated_type_width(field.data_type()))
        .sum::<usize>()
        .max(1)
}

fn estimate_logical_bytes(plan: &LogicalPlan, depth: usize) -> Option<usize> {
    if depth > 64 {
        return None;
    }
    match plan {
        LogicalPlan::TableScan(scan) => {
            let provider = source_as_provider(&scan.source).ok()?;
            let statistics = provider.statistics()?;
            let total = statistics.total_byte_size.get_value().copied()?;
            if total == 0 {
                return None;
            }
            let full_width = schema_width(provider.schema().as_ref());
            let projected_width = dfschema_width(scan.projected_schema.as_ref());
            let projected = (total as u128 * projected_width as u128 / full_width as u128)
                .max(1) as usize;
            Some(projected)
        }
        LogicalPlan::Filter(Filter {
            predicate, input, ..
        }) => {
            let child = estimate_logical_bytes(input, depth + 1)?;
            let selectivity = predicate_selectivity(predicate);
            Some(((child as f64) * selectivity).round().max(1.0) as usize)
        }
        LogicalPlan::Projection(Projection { input, schema, .. }) => {
            let child = estimate_logical_bytes(input, depth + 1)?;
            let input_width = dfschema_width(input.schema().as_ref());
            let output_width = dfschema_width(schema.as_ref());
            Some(
                ((child as u128 * output_width as u128) / input_width as u128).max(1)
                    as usize,
            )
        }
        LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. }) => {
            estimate_logical_bytes(input, depth + 1)
        }
        LogicalPlan::Aggregate(Aggregate { input, .. }) => {
            let child = estimate_logical_bytes(input, depth + 1)?;
            Some((child / 10).max(1))
        }
        LogicalPlan::Join(join)
            if join.join_type == JoinType::Inner && join.filter.is_none() =>
        {
            let left = estimate_logical_bytes(&join.left, depth + 1)?;
            let right = estimate_logical_bytes(&join.right, depth + 1)?;
            Some(left.saturating_add(right))
        }
        _ => None,
    }
}

fn predicate_selectivity(predicate: &Expr) -> f64 {
    match predicate {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::Eq => 0.1,
            Operator::NotEq => 0.9,
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                if !matches!(left.as_ref(), Expr::Literal(..))
                    && !matches!(right.as_ref(), Expr::Literal(..))
                {
                    0.5
                } else {
                    0.33
                }
            }
            Operator::And => predicate_selectivity(left) * predicate_selectivity(right),
            Operator::Or => {
                let l = predicate_selectivity(left);
                let r = predicate_selectivity(right);
                (l + r - l * r).min(1.0)
            }
            _ => 0.5,
        },
        Expr::Not(inner) => 1.0 - predicate_selectivity(inner),
        Expr::IsNull(_) | Expr::IsNotNull(_) => 0.1,
        Expr::Between(_) => 0.25,
        Expr::InList(_) => 0.1,
        Expr::Like(_) | Expr::SimilarTo(_) => 0.1,
        _ => 0.5,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::stats::Precision;
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::common::{Constraints, Statistics};
    use datafusion::datasource::MemTable;
    use datafusion::datasource::TableProvider;
    use datafusion::execution::session_state::SessionStateBuilder;
    use datafusion::logical_expr::TableType;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::prelude::SessionContext;

    #[derive(Debug)]
    struct SizedMemTable {
        inner: MemTable,
        bytes: usize,
        constraints: Option<Constraints>,
    }

    #[async_trait::async_trait]
    impl TableProvider for SizedMemTable {
        fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
            self.inner.schema()
        }

        fn constraints(&self) -> Option<&Constraints> {
            self.constraints.as_ref()
        }

        fn table_type(&self) -> TableType {
            TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn datafusion::catalog::Session,
            projection: Option<&[usize]>,
            filters: &[Expr],
            limit: Option<usize>,
        ) -> DFResult<Arc<dyn ExecutionPlan>> {
            self.inner.scan(state, projection, filters, limit).await
        }

        fn statistics(&self) -> Option<Statistics> {
            let mut stats = Statistics::new_unknown(&self.inner.schema());
            stats.total_byte_size = Precision::Inexact(self.bytes);
            Some(stats)
        }
    }

    fn sized_table(
        ctx: &SessionContext,
        name: &str,
        columns: &[&str],
        bytes: usize,
        unique: Option<usize>,
    ) {
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|name| Field::new(*name, DataType::Int64, false))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            columns
                .iter()
                .map(|_| Arc::new(Int64Array::from(vec![1, 2])) as _)
                .collect(),
        )
        .unwrap();
        let inner = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        let constraints = unique.map(|column| {
            Constraints::new_unverified(vec![Constraint::PrimaryKey(vec![column])])
        });
        ctx.register_table(
            name,
            Arc::new(SizedMemTable {
                inner,
                bytes,
                constraints,
            }),
        )
        .unwrap();
    }

    fn scan_names(plan: &LogicalPlan, out: &mut Vec<String>) {
        match plan {
            LogicalPlan::TableScan(scan) => out.push(scan.table_name.to_string()),
            LogicalPlan::Projection(projection) => scan_names(&projection.input, out),
            LogicalPlan::Join(join) => {
                scan_names(&join.left, out);
                scan_names(&join.right, out);
            }
            LogicalPlan::Filter(filter) => scan_names(&filter.input, out),
            _ => {}
        }
    }

    #[tokio::test]
    async fn reorders_chain_to_start_from_filtered_dimension() {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_optimizer_rule(Arc::new(JoinReorderRule))
            .build();
        let ctx = SessionContext::new_with_state(state);
        sized_table(&ctx, "facts", &["k", "d", "x"], 1_000_000, None);
        sized_table(&ctx, "dims", &["k", "d", "name"], 10_000, Some(0));
        sized_table(&ctx, "filtered", &["d", "flag"], 100, Some(0));

        let df = ctx
            .sql(
                "SELECT facts.x FROM facts \
                 JOIN dims ON facts.d = dims.k \
                 JOIN filtered ON dims.d = filtered.d \
                 WHERE filtered.flag = 1",
            )
            .await
            .unwrap();
        let plan = df.clone().into_optimized_plan().unwrap();
        let mut names = Vec::new();
        scan_names(&plan, &mut names);
        assert_eq!(
            names,
            vec![
                "filtered".to_string(),
                "dims".to_string(),
                "facts".to_string()
            ],
            "{plan}"
        );
        let mut count = 0usize;
        plan.apply(|node| {
            if matches!(node, LogicalPlan::TableScan(_)) {
                count += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert_eq!(count, 3);
        let _ = df.collect().await.unwrap();
    }
}
