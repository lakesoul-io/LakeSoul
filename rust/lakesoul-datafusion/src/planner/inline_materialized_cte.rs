// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Inline deterministic `WITH ... AS MATERIALIZED` CTEs for distributed plans.
//!
//! DataFusion plans a materialized CTE as a `MaterializedCteExec` owning a
//! shared buffer, which the distributed stage codec cannot serialize and
//! which would also block per-branch partition pruning.  Inlining each scan
//! with the CTE body is exact for deterministic bodies and lets the
//! distributed planner split and prune every branch independently.

use std::sync::Arc;

use datafusion::common::Result as DFResult;
use datafusion::common::tree_node::Transformed;
use datafusion::logical_expr::{LogicalPlan, MaterializedCtePlan};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use crate::planner::determinism::plan_is_repeatable;

#[derive(Debug, Default)]
pub struct InlineMaterializedCteRule;

impl OptimizerRule for InlineMaterializedCteRule {
    fn name(&self) -> &str {
        "lakesoul_inline_materialized_cte"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = &plan else {
            return Ok(Transformed::no(plan));
        };
        // Keep volatile or row-limiting materialized CTEs untouched:
        // evaluating the body twice could change their semantics.
        if !plan_is_repeatable(&cte.cte) {
            return Ok(Transformed::no(plan));
        }
        let id = cte.id;
        let body = Arc::clone(&cte.cte);
        let continuation = (*cte.continuation).clone();
        let inlined = continuation.transform_up_with_subqueries(|node| {
            Ok(match node {
                LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan))
                    if scan.id == id =>
                {
                    Transformed::yes((*body).clone())
                }
                other => Transformed::no(other),
            })
        })?;
        Ok(Transformed::yes(inlined.data))
    }
}
