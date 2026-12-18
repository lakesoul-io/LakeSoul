// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Join build-side and algorithm selection for LakeSoul plans.
//!
//! DataFusion's planner turns every equi-join into a sort-merge join when
//! `prefer_hash_join` is disabled, and its `JoinSelection` rule only swaps
//! hash-join inputs when it can compare their byte statistics.  Intermediate
//! joins from LakeSoul scans often lose `total_byte_size` in DataFusion's
//! join statistics, which leaves a large composite input on the build side.
//!
//! This rule runs before `JoinSelection` (and before `EnforceRequirements`):
//!
//! * A sort-merge join whose smaller input is estimated to fit in the hash
//!   build budget becomes a partitioned hash join.  Joins whose build side
//!   would not fit stay sort-merge, where DataFusion can spill; this keeps
//!   large joins from exhausting a bounded memory pool.
//! * Existence joins (semi/anti) prefer building their preserved input when
//!   it fits, so they filter the streaming side without sorting it.  Semi
//!   join output is bounded by the smaller side when the preserved join key
//!   is a global primary key; anti join output stays close to the preserved
//!   side.
//! * Scan byte estimates use the projected columns and a conservative
//!   compression-to-memory factor, so a narrow projection is not budgeted as
//!   its whole table file size.
//! * An existing hash join with a larger left (build) side is swapped when
//!   both sides have usable estimates, keeping the growing side streaming.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::common::JoinType;
use datafusion::common::Result as DFResult;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::PhysicalExprRef;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode, SortMergeJoinExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

use crate::physical_plan::lakesoul_scan::LakeSoulScanExec;

/// Default hash-build budget when no finite execution memory pool is
/// configured.  Finite pools get one sixth of their size (2.67 GiB at
/// 16 GiB), leaving headroom for row/hash overhead while allowing selective
/// dimension-side builds to use a hash join instead of sorting a large probe.
pub const DEFAULT_HASH_BUILD_BUDGET_BYTES: usize = 2 * 1024 * 1024 * 1024;

/// A build side at or below this size may be broadcast regardless of its
/// operator shape; larger broadcast builds are only chosen for an already
/// reduced join/aggregate result.
const SMALL_BROADCAST_BUILD_BYTES: usize = 64 * 1024 * 1024;

/// Compressed file bytes understate the Arrow buffers a scan feeds a hash
/// build.  Scale the projected byte share by a conservative expansion factor
/// before using it for build-side budgeting.
const SCAN_MEMORY_EXPANSION_NUM: usize = 5;
const SCAN_MEMORY_EXPANSION_DEN: usize = 2;

/// Physical rule that selects hash joins within a build-memory budget and
/// keeps the smaller input on the build side.
#[derive(Debug, Clone)]
pub struct LakeSoulJoinRule {
    hash_build_budget_bytes: usize,
    broadcast_build_budget_bytes: usize,
    demote_oversized_hash_joins: bool,
}

impl Default for LakeSoulJoinRule {
    fn default() -> Self {
        Self::new(DEFAULT_HASH_BUILD_BUDGET_BYTES)
    }
}

impl LakeSoulJoinRule {
    pub fn new(hash_build_budget_bytes: usize) -> Self {
        let hash_build_budget_bytes = hash_build_budget_bytes.max(1);
        Self {
            hash_build_budget_bytes,
            broadcast_build_budget_bytes: hash_build_budget_bytes
                .max(SMALL_BROADCAST_BUILD_BYTES),
            demote_oversized_hash_joins: false,
        }
    }

    /// Derive a conservative build budget from an execution memory pool.
    pub fn for_memory_limit(limit: Option<usize>) -> Self {
        match limit {
            Some(bytes) => Self {
                hash_build_budget_bytes: (bytes / 6).max(64 * 1024 * 1024),
                broadcast_build_budget_bytes: (bytes / 8).max(32 * 1024 * 1024),
                demote_oversized_hash_joins: false,
            },
            None => Self::new(DEFAULT_HASH_BUILD_BUDGET_BYTES),
        }
    }

    /// Enforce the build budget on joins that were planned directly as hash
    /// joins (for example a refresh session with `prefer_hash_join = true`):
    /// an oversized unspillable hash build falls back to a spillable
    /// sort-merge join.  Host sessions keep their own selection.  The
    /// enforcing budget is deliberately conservative (an eighth of the
    /// ordinary estimate) because refresh plans often stack several joins
    /// whose build sides share the same finite pool, while hash joins cannot
    /// spill.
    pub fn enforce_hash_budget(mut self) -> Self {
        self.demote_oversized_hash_joins = true;
        self.hash_build_budget_bytes =
            (self.hash_build_budget_bytes / 8).max(64 * 1024 * 1024);
        self
    }

    /// Fall back from an oversized hash join to a sort-merge join, keeping
    /// the original input order and output projection so the schema is
    /// unchanged.
    fn demote_hash_join(
        &self,
        join: &HashJoinExec,
        left: usize,
        right: usize,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        if !self.demote_oversized_hash_joins
            || join.null_aware
            || join.dynamic_filter_expr().is_some()
            || join.on().is_empty()
        {
            return Ok(None);
        }
        let smaller = left.min(right);
        if smaller <= self.hash_build_budget_bytes {
            return Ok(None);
        }
        let sort_merge = SortMergeJoinExec::try_new(
            Arc::clone(join.left()),
            Arc::clone(join.right()),
            join.on().to_vec(),
            join.filter().cloned(),
            *join.join_type(),
            vec![datafusion::arrow::compute::SortOptions::default(); join.on().len()],
            join.null_equality(),
        )?;
        let sort_merge = if join.projection.is_some() {
            Arc::new(
                sort_merge.with_projection(
                    join.projection
                        .as_ref()
                        .map(|projection| projection.to_vec()),
                )?,
            )
        } else {
            Arc::new(sort_merge)
        };
        Ok(Some(sort_merge))
    }

    /// Choose a broadcast (`CollectLeft`) hash join when a small build side
    /// would otherwise force the large probe side through a hash repartition.
    ///
    /// `CollectLeft` builds the left input once on one partition and probes
    /// every right partition in place.  For semi/anti joins that keeps the
    /// preserved side as the build side.  For inner joins we broadcast the
    /// smaller side only when it is clearly safe: either tiny, or an already
    /// reduced join/aggregate result within the broadcast budget.
    fn try_broadcast(
        &self,
        join: &HashJoinExec,
        left: usize,
        right: usize,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        let join_type = *join.join_type();
        if is_existence_join(join_type) {
            let preserved_is_left =
                matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti);
            let (preserved, preserved_bytes) = if preserved_is_left {
                (join.left(), left)
            } else {
                (join.right(), right)
            };
            if !can_broadcast_build(
                preserved,
                preserved_bytes,
                self.broadcast_build_budget_bytes,
            ) {
                return Ok(None);
            }
            let plan: Arc<dyn ExecutionPlan> = if preserved_is_left {
                Arc::new(
                    join.builder()
                        .with_partition_mode(PartitionMode::CollectLeft)
                        .build()?,
                )
            } else {
                join.swap_inputs(PartitionMode::CollectLeft)?
            };
            return Ok(Some(plan));
        }
        if join_type == JoinType::Inner {
            let (small, small_bytes, small_is_left) = if left <= right {
                (join.left(), left, true)
            } else {
                (join.right(), right, false)
            };
            if !can_broadcast_build(small, small_bytes, self.broadcast_build_budget_bytes)
            {
                return Ok(None);
            }
            let plan: Arc<dyn ExecutionPlan> = if small_is_left {
                Arc::new(
                    join.builder()
                        .with_partition_mode(PartitionMode::CollectLeft)
                        .build()?,
                )
            } else {
                join.swap_inputs(PartitionMode::CollectLeft)?
            };
            return Ok(Some(plan));
        }
        Ok(None)
    }
}

/// Estimate the bytes a plan's input would occupy during a hash build.
///
/// `StatisticsContext` gives exact scan-byte sums after filter selectivity,
/// but DataFusion leaves byte estimates absent for intermediate joins and
/// grouped aggregates.  Fall back to the largest known child estimate, with
/// simple selectivity factors for filters and grouped aggregates.
fn statistics_bytes(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let context = StatisticsContext::new();
    context
        .compute_arc(plan, &StatisticsArgs::new())
        .ok()
        .and_then(|stats| {
            stats
                .total_byte_size
                .get_value()
                .copied()
                .filter(|bytes| *bytes > 0)
        })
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

fn estimated_schema_width(schema: &Schema) -> usize {
    schema
        .fields()
        .iter()
        .map(|field| estimated_type_width(field.data_type()))
        .sum::<usize>()
        .max(1)
}

/// Compressed bytes read by a scan for its projected columns only.
///
/// LakeSoul scan statistics currently sum whole file sizes, even when the
/// scan projects a few columns.  Scale by the projected share of the table
/// schema and then apply a conservative compression-to-memory factor so a
/// wide fact table's two-column scan is not mistaken for its full file size.
fn projected_scan_bytes(scan: &LakeSoulScanExec) -> Option<usize> {
    let mut total = 0u64;
    let mut known = false;
    for unit in scan.work_units() {
        for file in &unit.files {
            let bytes = match &file.range {
                Some(range) => (range.end - range.start).max(0) as u64,
                None => match file.size {
                    Some(size) => size,
                    None => continue,
                },
            };
            known = true;
            total = total.saturating_add(bytes);
        }
    }
    if !known || total == 0 {
        return None;
    }
    let config = scan.scan_config();
    let full_width = estimated_schema_width(&config.table_schema);
    let output_width = estimated_schema_width(scan.schema().as_ref()).min(full_width);
    let projected =
        (total as u128 * output_width as u128 / full_width as u128).max(1) as usize;
    Some(projected.saturating_mul(SCAN_MEMORY_EXPANSION_NUM) / SCAN_MEMORY_EXPANSION_DEN)
}

fn primary_key_matches(plan: &Arc<dyn ExecutionPlan>, keys: &[&PhysicalExprRef]) -> bool {
    let Some(scan) = plan.downcast_ref::<LakeSoulScanExec>() else {
        return false;
    };
    let mut key_names = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(column) = key.downcast_ref::<Column>() else {
            return false;
        };
        key_names.push(column.name());
    }
    let io_config = &scan.scan_config().io_config;
    let primary_keys = io_config.primary_keys_slice();
    // LakeSoul primary keys are unique only inside one range partition, so a
    // global unique key must also cover every range-partition column.
    !primary_keys.is_empty()
        && primary_keys
            .iter()
            .all(|primary| key_names.iter().any(|key| *key == primary))
        && io_config
            .range_partitions_slice()
            .iter()
            .all(|partition| key_names.iter().any(|key| *key == partition))
}

fn existence_join_bytes(
    plan: &Arc<dyn ExecutionPlan>,
    join_type: JoinType,
    left: &Arc<dyn ExecutionPlan>,
    right: &Arc<dyn ExecutionPlan>,
    on: &[(PhysicalExprRef, PhysicalExprRef)],
) -> Option<usize> {
    let (preserved, other, preserved_keys): (
        &Arc<dyn ExecutionPlan>,
        &Arc<dyn ExecutionPlan>,
        Vec<&PhysicalExprRef>,
    ) = match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti => {
            (left, right, on.iter().map(|(left, _)| left).collect())
        }
        JoinType::RightSemi | JoinType::RightAnti => {
            (right, left, on.iter().map(|(_, right)| right).collect())
        }
        _ => return None,
    };
    let preserved_bytes = estimated_plan_bytes(preserved)?;
    let output_width = estimated_schema_width(plan.schema().as_ref());
    let preserved_width = estimated_schema_width(preserved.schema().as_ref()).max(1);
    let preserved_rows =
        (preserved_bytes as u128 / preserved_width as u128).max(1) as usize;
    let mut output_bytes = preserved_rows.saturating_mul(output_width);
    if matches!(join_type, JoinType::LeftSemi | JoinType::RightSemi)
        && primary_key_matches(preserved, &preserved_keys)
        && let Some(other_bytes) = estimated_plan_bytes(other)
    {
        let other_width = estimated_schema_width(other.schema().as_ref()).max(1);
        let other_rows = (other_bytes as u128 / other_width as u128).max(1) as usize;
        let capped = other_rows.min(preserved_rows).saturating_mul(output_width);
        output_bytes = output_bytes.min(capped);
    }
    Some(output_bytes.max(1))
}

fn estimated_plan_bytes(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if let Some(scan) = plan.downcast_ref::<LakeSoulScanExec>()
        && let Some(bytes) = projected_scan_bytes(scan)
    {
        return Some(bytes);
    }
    let direct = statistics_bytes(plan);
    if let Some(join) = plan.downcast_ref::<HashJoinExec>()
        && let Some(bytes) = existence_join_bytes(
            plan,
            *join.join_type(),
            join.left(),
            join.right(),
            join.on(),
        )
    {
        return Some(bytes);
    }
    if let Some(join) = plan.downcast_ref::<SortMergeJoinExec>()
        && let Some(bytes) = existence_join_bytes(
            plan,
            join.join_type(),
            join.left(),
            join.right(),
            join.on(),
        )
    {
        return Some(bytes);
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let child = estimated_plan_bytes(filter.input());
        let scaled = child.map(|bytes| {
            bytes
                .saturating_mul(filter.default_selectivity() as usize)
                .div_ceil(100)
                .max(1)
        });
        // DataFusion's filter statistics sometimes leave an inequality at
        // selectivity 1.0 when column bounds are unavailable.  The default
        // selectivity bounds the hash-build estimate even when a projection
        // above the filter carries DataFusion's unfiltered byte count.
        return match (direct, scaled) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, b) => b,
        };
    }
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        let grouped = if aggregate.group_expr().is_empty() {
            // A global aggregate emits one row per partition at most.
            Some(1)
        } else {
            let child = aggregate.children().first().copied()?;
            let child_bytes = estimated_plan_bytes(child)?;
            // Grouped aggregates reduce rows; without input row counts this
            // is a coarse lower bound that still keeps huge fact-side scans
            // out of unspillable hash build tables.
            Some((child_bytes / 4).max(1))
        };
        return match (direct, grouped) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, b) => b,
        };
    }
    let children = plan.children();
    if children.is_empty() {
        return direct;
    }
    let mut total = 0usize;
    let mut any = false;
    for child in children {
        if let Some(bytes) = estimated_plan_bytes(child) {
            total = total.saturating_add(bytes);
            any = true;
        }
    }
    let recursive = any.then_some(total);
    match (direct, recursive) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, b) => b,
    }
}

fn is_existence_join(join_type: JoinType) -> bool {
    matches!(
        join_type,
        JoinType::LeftSemi
            | JoinType::RightSemi
            | JoinType::LeftAnti
            | JoinType::RightAnti
    )
}

fn is_reduced_join_root(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return is_reduced_join_root(projection.input());
    }
    plan.downcast_ref::<HashJoinExec>().is_some()
        || plan.downcast_ref::<SortMergeJoinExec>().is_some()
        || plan.downcast_ref::<AggregateExec>().is_some()
}

fn can_broadcast_build(
    plan: &Arc<dyn ExecutionPlan>,
    bytes: usize,
    budget: usize,
) -> bool {
    bytes > 0
        && bytes <= budget
        && (bytes <= SMALL_BROADCAST_BUILD_BYTES || is_reduced_join_root(plan))
}

impl PhysicalOptimizerRule for LakeSoulJoinRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            if let Some(join) = node.downcast_ref::<SortMergeJoinExec>() {
                let (Some(left), Some(right)) = (
                    estimated_plan_bytes(join.left()),
                    estimated_plan_bytes(join.right()),
                ) else {
                    return Ok(Transformed::no(node));
                };
                let join_type = join.join_type();
                let existence = is_existence_join(join_type);
                // A semi/anti join outputs its preserved side.  Building that
                // side keeps the output filtering local when it fits; only
                // swap to build the other side when the preserved side is too
                // large.
                let (fits, swap) = if existence && left <= self.hash_build_budget_bytes {
                    (true, false)
                } else {
                    (
                        left.min(right) <= self.hash_build_budget_bytes,
                        left > right && right > 0,
                    )
                };
                if !fits {
                    return Ok(Transformed::no(node));
                }
                let hash = HashJoinExec::try_new(
                    Arc::clone(join.left()),
                    Arc::clone(join.right()),
                    join.on().to_vec(),
                    join.filter().clone(),
                    &join_type,
                    None,
                    PartitionMode::Auto,
                    join.null_equality(),
                    false,
                )?;
                if let Some(broadcast) = self.try_broadcast(&hash, left, right)? {
                    return Ok(Transformed::yes(broadcast));
                }
                let hash: Arc<dyn ExecutionPlan> = if swap {
                    hash.swap_inputs(PartitionMode::Auto)?
                } else {
                    Arc::new(hash)
                };
                return Ok(Transformed::yes(hash));
            }
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            let mode = *join.partition_mode();
            if !matches!(
                mode,
                PartitionMode::Auto
                    | PartitionMode::Partitioned
                    | PartitionMode::CollectLeft
            ) || !join.join_type().supports_swap()
                || join.null_aware
                || join.dynamic_filter_expr().is_some()
            {
                return Ok(Transformed::no(node));
            }
            let (Some(left), Some(right)) = (
                estimated_plan_bytes(join.left()),
                estimated_plan_bytes(join.right()),
            ) else {
                return Ok(Transformed::no(node));
            };
            if mode == PartitionMode::CollectLeft {
                // Single-partition sessions plan hash joins as CollectLeft
                // directly.  An inner join still should not build the larger
                // side; swapping keeps the smaller input in the build table.
                if *join.join_type() == JoinType::Inner && left > right && right > 0 {
                    return join.swap_inputs(mode).map(Transformed::yes);
                }
                return Ok(Transformed::no(node));
            }
            if let Some(broadcast) = self.try_broadcast(join, left, right)? {
                return Ok(Transformed::yes(broadcast));
            }
            if is_existence_join(*join.join_type())
                && left <= self.hash_build_budget_bytes
            {
                return Ok(Transformed::no(node));
            }
            if let Some(sort_merge) = self.demote_hash_join(join, left, right)? {
                return Ok(Transformed::yes(sort_merge));
            }
            if left > right && right > 0 {
                return join.swap_inputs(mode).map(Transformed::yes);
            }
            Ok(Transformed::no(node))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "lakesoul_join_selection"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_is_a_sixth_of_the_pool() {
        let rule = LakeSoulJoinRule::for_memory_limit(Some(16 * 1024 * 1024 * 1024));
        assert_eq!(rule.hash_build_budget_bytes, (16 * 1024 * 1024 * 1024) / 6);
        assert_eq!(
            rule.broadcast_build_budget_bytes,
            (16 * 1024 * 1024 * 1024) / 8
        );
        let tiny = LakeSoulJoinRule::for_memory_limit(Some(1024 * 1024));
        assert_eq!(tiny.hash_build_budget_bytes, 64 * 1024 * 1024);
        assert_eq!(tiny.broadcast_build_budget_bytes, 32 * 1024 * 1024);
        let enforcing = LakeSoulJoinRule::for_memory_limit(Some(16 * 1024 * 1024 * 1024))
            .enforce_hash_budget();
        assert!(enforcing.demote_oversized_hash_joins);
        assert_eq!(
            enforcing.hash_build_budget_bytes,
            ((16 * 1024 * 1024 * 1024) / 6 / 8).max(64 * 1024 * 1024)
        );
        let unbounded = LakeSoulJoinRule::for_memory_limit(None);
        assert_eq!(
            unbounded.hash_build_budget_bytes,
            DEFAULT_HASH_BUILD_BUDGET_BYTES
        );
        assert_eq!(
            unbounded.broadcast_build_budget_bytes,
            DEFAULT_HASH_BUILD_BUDGET_BYTES
        );
    }
}
