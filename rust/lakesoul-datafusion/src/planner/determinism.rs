// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Repeatability checks for logical plan subtrees.

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr, LogicalPlan};

/// Whether `plan` evaluates to the same rows every time it is executed.
///
/// Optimizer rules may duplicate a subtree (for example the dimension side of
/// an existence join).  That is only exact when the subtree contains no
/// volatile expressions, no order-sensitive aggregates or windows, no
/// row-limiting operators (`LIMIT`, top-k sort fetch, scan fetch/skip pushdown
/// or `DISTINCT ON`), and no subqueries whose plans could contain them.
pub(crate) fn plan_is_repeatable(plan: &LogicalPlan) -> bool {
    let mut repeatable = true;
    let result = plan.apply_with_subqueries(|node| {
        if matches!(
            node,
            LogicalPlan::Extension(_)
                | LogicalPlan::Limit(_)
                | LogicalPlan::Window(_)
                | LogicalPlan::Distinct(datafusion::logical_expr::Distinct::On(_))
        ) {
            repeatable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let LogicalPlan::TableScan(scan) = node
            && (scan.fetch.is_some() || scan.skip.is_some())
        {
            repeatable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        if let LogicalPlan::Sort(sort) = node
            && sort.fetch.is_some()
        {
            repeatable = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        for expr in node.expressions() {
            let nondeterministic = expr
                .exists(|expr| {
                    Ok(expr.is_volatile_node()
                        || matches!(expr, Expr::WindowFunction(_))
                        || matches!(
                            expr,
                            Expr::AggregateFunction(function)
                                if !function
                                    .func
                                    .order_sensitivity()
                                    .is_insensitive()
                        )
                        || matches!(
                            expr,
                            Expr::ScalarSubquery(_)
                                | Expr::Exists(_)
                                | Expr::InSubquery(_)
                                | Expr::SetComparison(_)
                        ))
                })
                .unwrap_or(true);
            if nondeterministic {
                repeatable = false;
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    result.is_ok() && repeatable
}
