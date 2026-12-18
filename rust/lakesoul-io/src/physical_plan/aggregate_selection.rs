// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Aggregate stage selection for LakeSoul scans.
//!
//! DataFusion plans a grouped aggregate over a distributed scan as a partial
//! aggregate per input partition, a hash repartition on the group keys, and a
//! final aggregate.  That is profitable when the partial stage collapses most
//! rows.  It is counterproductive when the scan is bucketed by a *composite*
//! primary key whose prefix is the group key: the hash bucket mixes the
//! composite key, so rows of one group are spread over every scan partition
//! and the partial stage barely reduces the input.  The query then builds
//! duplicate hash tables for almost every input row and shuffles the
//! un-reduced partial states.
//!
//! For that shape this rule replaces the partial/final pair with one
//! `SinglePartitioned` aggregate after an explicit hash repartition on the
//! group keys.  The repartition shuffles raw input once, and the aggregate
//! builds only the final group states.  The input scan is detected from the
//! physical plan, so the rule only fires for LakeSoul scans whose persisted
//! bucket columns make the partial stage ineffective.

use std::sync::Arc;

use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::Partitioning;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

use crate::physical_plan::lakesoul_scan::LakeSoulScanExec;

#[derive(Debug, Default, Clone)]
pub struct LakeSoulAggregateStageRule;

impl PhysicalOptimizerRule for LakeSoulAggregateStageRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let target_partitions = config.execution.target_partitions;
        if target_partitions <= 1 {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let Some(final_agg) = node.downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            if final_agg.mode() != &AggregateMode::FinalPartitioned
                || final_agg.limit_options().is_some()
            {
                return Ok(Transformed::no(node));
            }
            let Some(partial) = final_agg.input().downcast_ref::<AggregateExec>() else {
                return Ok(Transformed::no(node));
            };
            if partial.mode() != &AggregateMode::Partial
                || partial.limit_options().is_some()
                || partial.aggr_expr().is_empty()
                || partial.group_expr().is_empty()
                || partial.group_expr().has_grouping_set()
            {
                return Ok(Transformed::no(node));
            }
            if !input_is_scattered_composite_prefix(partial)
                || !prefix_is_known_high_cardinality(partial)
            {
                return Ok(Transformed::no(node));
            }
            let group_exprs = partial.group_expr().input_exprs();
            let partitioning = Partitioning::Hash(group_exprs, target_partitions.max(1));
            let Ok(repartition) =
                RepartitionExec::try_new(Arc::clone(partial.input()), partitioning)
            else {
                return Ok(Transformed::no(node));
            };
            let Ok(replacement) = AggregateExec::try_new(
                AggregateMode::SinglePartitioned,
                partial.group_expr().clone(),
                partial.aggr_expr().to_vec(),
                partial.filter_expr().to_vec(),
                Arc::new(repartition),
                partial.input_schema(),
            ) else {
                return Ok(Transformed::no(node));
            };
            if replacement.schema() != final_agg.schema() {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(Arc::new(replacement) as _))
        })
        .data()
    }

    fn name(&self) -> &str {
        "lakesoul_aggregate_selection"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Whether the group-key prefix is known to be high-cardinality.
///
/// Replacing the partial/final pair with a single shuffled aggregate only pays
/// off when the partial stage barely reduces rows.  Without column NDV
/// statistics (or when the prefix has few groups), keep DataFusion's default
/// partial/final plan so a low-cardinality prefix still collapses before the
/// shuffle.
fn prefix_is_known_high_cardinality(partial: &AggregateExec) -> bool {
    let Ok(statistics) =
        StatisticsContext::new().compute_arc(partial.input(), &StatisticsArgs::new())
    else {
        return false;
    };
    let Some(rows) = statistics
        .num_rows
        .get_value()
        .copied()
        .filter(|rows| *rows > 0)
    else {
        return false;
    };
    let Some(max_distinct) =
        partial
            .group_expr()
            .input_exprs()
            .iter()
            .try_fold(0usize, |max, expr| {
                let column = expr.downcast_ref::<Column>()?;
                let column_stats = statistics.column_statistics.get(column.index())?;
                let distinct = column_stats.distinct_count.get_value().copied()?;
                Some(max.max(distinct))
            })
    else {
        return false;
    };
    // The combined group count is at least the largest single-column NDV;
    // require the prefix to retain at least a quarter of the input rows.
    max_distinct.saturating_mul(4) >= rows
}

/// Whether the partial aggregate's input is a LakeSoul scan bucketed on a
/// composite key whose strict prefix is the aggregate's group key.
fn input_is_scattered_composite_prefix(aggregate: &AggregateExec) -> bool {
    let group_exprs = aggregate.group_expr().input_exprs();
    if group_exprs.is_empty() {
        return false;
    }
    let mut resolved_group_columns = Vec::with_capacity(group_exprs.len());
    let mut resolved_plan: Option<Arc<dyn ExecutionPlan>> = None;
    for expr in &group_exprs {
        let Some(column) = expr.downcast_ref::<Column>() else {
            return false;
        };
        let Some((scan_plan, column_name)) =
            resolve_leaf_scan_column(aggregate.input(), column.clone())
        else {
            return false;
        };
        let Some(existing) = &resolved_plan else {
            resolved_plan = Some(Arc::clone(&scan_plan));
            resolved_group_columns.push(column_name);
            continue;
        };
        if !Arc::ptr_eq(existing, &scan_plan) {
            return false;
        }
        resolved_group_columns.push(column_name);
    }
    let Some(scan_plan) = resolved_plan else {
        return false;
    };
    let Some(scan) = scan_plan.downcast_ref::<LakeSoulScanExec>() else {
        return false;
    };
    let io_config = &scan.scan_config().io_config;
    if io_config.hash_bucket_num() <= 1 {
        return false;
    }
    let bucket_columns = io_config.hash_partitioning_columns_slice();
    if resolved_group_columns.len() >= bucket_columns.len() {
        return false;
    }
    bucket_columns
        .iter()
        .zip(resolved_group_columns.iter())
        .all(|(bucket, group)| bucket == group)
}

fn resolve_leaf_scan_column(
    plan: &Arc<dyn ExecutionPlan>,
    mut column: Column,
) -> Option<(Arc<dyn ExecutionPlan>, String)> {
    let mut current = Arc::clone(plan);
    loop {
        if current.downcast_ref::<LakeSoulScanExec>().is_some() {
            let field = current.schema().field(column.index()).clone();
            return Some((current, field.name().clone()));
        }
        if let Some(projection) = current.downcast_ref::<ProjectionExec>() {
            let expr = projection.expr().get(column.index())?.expr.clone();
            let inner = expr.downcast_ref::<Column>()?.clone();
            current = Arc::clone(projection.input());
            column = inner;
            continue;
        }
        if let Some(filter) = current.downcast_ref::<FilterExec>() {
            if filter.projection().is_some() {
                return None;
            }
            current = Arc::clone(filter.input());
            continue;
        }
        return None;
    }
}
