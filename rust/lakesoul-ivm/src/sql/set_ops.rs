// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The `INTERSECT`/`EXCEPT` analyzer.

use super::*;

/// `INTERSECT`/`EXCEPT` and null-aware semi/anti predicates.
///
/// These plan as null-aware joins. A NULL-capable join column is matched
/// null-safely (`NULL` matches `NULL`), and the `ALL` variants count the
/// matches on both sides. The match counting still coincides with the
/// semi/anti semantics when the left rows are unique on the join columns
/// (their primary key is covered), which is the subset maintained here;
/// everything else is rejected.
pub(super) fn analyze_set_operation(
    join: &Join,
    projection: Option<&Projection>,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    let anti = match join.join_type {
        JoinType::LeftSemi => false,
        JoinType::LeftAnti => true,
        _ => {
            return Err(unsupported(
                "a null-aware join predicate is only maintained for semi/anti \
                 joins and a two-source inner join",
            ));
        }
    };
    if join.filter.is_some() {
        return Err(unsupported("INTERSECT/EXCEPT with a residual condition"));
    }
    // The distinct variants wrap the left side in a distinct aggregate.
    let left_source = peel(&join.left);
    let left_plan = if let LogicalPlan::Aggregate(aggregate) = left_source {
        if !aggregate.aggr_expr.is_empty() {
            return Err(unsupported("INTERSECT/EXCEPT with aggregates on the left"));
        }
        peel(&aggregate.input)
    } else {
        left_source
    };
    let left_input = join_input(left_plan, tables)?;
    let right_input = join_input(&join.right, tables)?;
    let left = left_input.table;
    let right = right_input.table;
    let (left_alias, right_alias) =
        (left_input.alias.as_deref(), right_input.alias.as_deref());
    let mut join_keys = Vec::new();
    for (left_expr, right_expr) in &join.on {
        let left_column = column_of(left_expr)
            .ok_or_else(|| unsupported("set-operation keys must be plain columns"))?;
        let right_column = column_of(right_expr)
            .ok_or_else(|| unsupported("set-operation keys must be plain columns"))?;
        if left_column.name != right_column.name {
            return Err(unsupported(
                "set-operation keys must share their names on both sides",
            ));
        }
        join_keys.push(left_column.name.clone());
    }
    join_keys.sort();
    join_keys.dedup();
    if join_keys.is_empty() {
        return Err(unsupported("a set operation needs at least one key"));
    }
    if left.primary_keys.is_empty() {
        return Err(unsupported("a set operation needs a keyed left source"));
    }
    // A null-aware predicate (`EXISTS ... IS NOT DISTINCT FROM`) is
    // decorrelated into a `__correlated_sq_*` subquery alias; a set operation
    // is not.  Only the latter carries per-tuple match counts, so the left
    // uniqueness requirement is only relaxed there.
    let correlated = join.on.iter().any(|(_, right)| {
        column_of(right)
            .and_then(|column| column.relation.as_ref())
            .is_some_and(|relation| relation.table().starts_with("__correlated_sq_"))
    });
    let distinct_variant = matches!(left_source, LogicalPlan::Aggregate(_));
    let left_unique = left.primary_keys.iter().all(|key| join_keys.contains(key));
    let count_mode = if left_unique || correlated {
        // Membership semantics: every left row is checked on its own.
        false
    } else if distinct_variant {
        return Err(unsupported(
            "a set operation left rows must be unique on the join columns",
        ));
    } else {
        // `INTERSECT ALL` / `EXCEPT ALL` over a repeated left.
        true
    };
    // A NULL-capable join column makes the join null-aware: NULL matches
    // NULL, exactly as the set operations do.
    let mut null_safe = false;
    for key in &join_keys {
        let left_field = left.schema.field_with_name(key).map_err(|_| {
            unsupported(format!("set-operation key {key} is not in the left source"))
        })?;
        let right_field = right.schema.field_with_name(key).map_err(|_| {
            unsupported(format!(
                "set-operation key {key} is not in the right source"
            ))
        })?;
        null_safe = null_safe || left_field.is_nullable() || right_field.is_nullable();
    }
    // The peeled distinct must not have grouped on extra columns: the
    // projected tuples must be the distinct ones.
    if let LogicalPlan::Aggregate(aggregate) = left_source {
        let mut distinct = Vec::new();
        for expr in &aggregate.group_expr {
            let column = column_of(expr).ok_or_else(|| {
                unsupported("set-operation distinct keys must be plain columns")
            })?;
            distinct.push(column.name.clone());
        }
        distinct.sort();
        distinct.dedup();
        if distinct != join_keys {
            return Err(unsupported(
                "a set operation over a distinct projection of other columns",
            ));
        }
    }
    let mut output_columns =
        semi_anti_output_columns(join, projection, left_alias, right_alias, left, right)?;
    // The MV is keyed by the left row identity; materialize the primary key
    // when the select list does not carry it.
    for key in &left.primary_keys {
        if !output_columns.contains(key) {
            output_columns.push(key.clone());
        }
    }
    Ok(ViewSpec::SemiAnti {
        view_id: request.view_id.clone(),
        left_table_id: left.table_id.clone(),
        right_table_id: right.table_id.clone(),
        mv_table_id: request.mv_table_id.clone(),
        join_keys,
        conditions: Vec::new(),
        output_columns,
        anti,
        left_filter: left_input.filter.clone(),
        right_filter: right_input.filter.clone(),
        null_safe,
        count_mode,
        right_aggregate: None,
        right_keys: Vec::new(),
        match_predicate: None,
    })
}

/// Names the SQL planner gives the per-row counts and the copy list of an
/// `INTERSECT ALL` / `EXCEPT ALL` plan (LakeSoul's `datafusion-sql` patch,
/// after apache/datafusion#25767). The planner appends `_<n>` when an input
/// column already has the name.
const SET_OPERATION_LEFT_COUNT: &str = "__datafusion_set_operation_left_count";
const SET_OPERATION_RIGHT_COUNT: &str = "__datafusion_set_operation_right_count";
const SET_OPERATION_COPIES: &str = "__datafusion_set_operation_copies";

/// Restores the semi/anti join form of `INTERSECT ALL` / `EXCEPT ALL`.
///
/// The SQL planner counts every distinct row of each side, joins the counts
/// null-safely (inner for `INTERSECT ALL`, left for `EXCEPT ALL`) and expands
/// each row back into `min(m, n)` or `max(m - n, 0)` copies with
/// `unnest(range(...))`. The analyzer maintains those multiplicities itself
/// from the null-safe semi/anti join of the two inputs (`count_mode` in
/// [`analyze_set_operation`]), so the plan is analyzed in that form.
///
/// The result is for analysis only: executed, the bare join would return
/// membership semantics, not the multiset counts.
pub(crate) fn restore_set_operation_joins(plan: &LogicalPlan) -> Result<LogicalPlan> {
    let mut restored = false;
    plan.clone()
        .transform_up_with_subqueries(|node| {
            if let Some(join) = set_operation_join(&node)? {
                restored = true;
                return Ok(Transformed::yes(join));
            }
            if restored {
                // The join drops the counts and the copy column, so the
                // schemas above it are rebuilt.
                return node.recompute_schema().map(Transformed::yes);
            }
            Ok(Transformed::no(node))
        })
        .map(|transformed| transformed.data)
        .map_err(|error| unsupported(format!("restore INTERSECT/EXCEPT ALL: {error}")))
}

/// The semi/anti join of the counted inputs, when `node` is the `Unnest` that
/// expands the copies of an `INTERSECT ALL` / `EXCEPT ALL`.
fn set_operation_join(
    node: &LogicalPlan,
) -> datafusion::error::Result<Option<LogicalPlan>> {
    let LogicalPlan::Unnest(unnest) = node else {
        return Ok(None);
    };
    if !matches!(
        unnest.exec_columns.as_slice(),
        [column] if column.name.starts_with(SET_OPERATION_COPIES)
    ) {
        return Ok(None);
    }
    // The copy-count projection, and for `EXCEPT ALL` the filter that drops
    // the rows without surplus copies.
    let mut input = unnest.input.as_ref();
    loop {
        match input {
            LogicalPlan::Projection(projection) => input = &projection.input,
            LogicalPlan::Filter(filter) => input = &filter.input,
            _ => break,
        }
    }
    let LogicalPlan::Join(join) = input else {
        return Ok(None);
    };
    let join_type = match join.join_type {
        JoinType::Inner => JoinType::LeftSemi,
        JoinType::Left => JoinType::LeftAnti,
        _ => return Ok(None),
    };
    if join.null_equality != NullEquality::NullEqualsNull || join.filter.is_some() {
        return Ok(None);
    }
    let (Some(left), Some(right)) = (
        counted_input(&join.left, SET_OPERATION_LEFT_COUNT),
        counted_input(&join.right, SET_OPERATION_RIGHT_COUNT),
    ) else {
        return Ok(None);
    };
    // The aggregates group by plain columns, so the join keys name the
    // columns of their inputs as well.
    Join::try_new(
        Arc::clone(left),
        Arc::clone(right),
        join.on.clone(),
        None,
        join_type,
        datafusion::logical_expr::JoinConstraint::On,
        NullEquality::NullEqualsNull,
        false,
    )
    .map(|join| Some(LogicalPlan::Join(join)))
}

/// The input of `plan` when it is the per-row count of one set-operation side.
fn counted_input<'a>(plan: &'a LogicalPlan, count: &str) -> Option<&'a Arc<LogicalPlan>> {
    let LogicalPlan::Aggregate(aggregate) = plan else {
        return None;
    };
    let counted = aggregate.aggr_expr.len() == 1
        && aggregate
            .group_expr
            .iter()
            .all(|expr| matches!(expr, Expr::Column(_)))
        && aggregate
            .schema
            .field(aggregate.group_expr.len())
            .name()
            .starts_with(count);
    counted.then_some(&aggregate.input)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::test_helpers::*;

    #[tokio::test]
    async fn analyzes_set_operations() {
        // INTERSECT/EXCEPT are maintained when NULL can never appear in a
        // join column and the left rows are unique per join tuple: the
        // semi/anti semantics then coincide with the set operations.
        for (sql, anti) in [
            ("select k, v from src intersect select k, v from dim", false),
            ("select k, v from src except select k, v from dim", true),
            (
                "select k, v from src intersect all select k, v from dim",
                false,
            ),
            ("select k, v from src except all select k, v from dim", true),
        ] {
            let analyzed =
                analyze_multi(sql, vec![source_table("src"), source_table("dim")])
                    .await
                    .unwrap();
            let ViewSpec::SemiAnti {
                join_keys,
                output_columns,
                anti: analyzed_anti,
                null_safe,
                ..
            } = analyzed.spec
            else {
                panic!("expected a semi/anti spec");
            };
            assert_eq!(join_keys, vec!["k".to_string(), "v".to_string()]);
            assert_eq!(output_columns, vec!["k".to_string(), "v".to_string()]);
            assert_eq!(analyzed_anti, anti);
            assert!(!null_safe);
        }

        // A null-aware EXISTS over non-nullable keys is the same semi join.
        let analyzed = analyze_multi(
            "select k from src where exists (select 1 from dim \
             where dim.k is not distinct from src.k)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti { anti, .. } = analyzed.spec else {
            panic!("expected a semi/anti spec");
        };
        assert!(!anti);

        // A NULL-capable join column makes the view null-safe.
        let mut nullable = source_table("dim");
        nullable.schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("g", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let analyzed = analyze_multi(
            "select k, v from src intersect select k, v from dim",
            vec![source_table("src"), nullable],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti { null_safe, .. } = analyzed.spec else {
            panic!("expected a semi/anti spec");
        };
        assert!(null_safe);
    }

    #[tokio::test]
    async fn analyzes_count_set_operations() {
        // A repeated left over a set operation keeps the multiplicity
        // competition (`INTERSECT ALL` keeps min(count_l, count_r) copies,
        // `EXCEPT ALL` the surplus); the MV materializes the left key.
        for (sql, anti) in [
            ("select g from src intersect all select g from dim", false),
            ("select g from src except all select g from dim", true),
        ] {
            let analyzed =
                analyze_multi(sql, vec![source_table("src"), source_table("dim")])
                    .await
                    .unwrap();
            let ViewSpec::SemiAnti {
                count_mode,
                anti: analyzed_anti,
                output_columns,
                ..
            } = analyzed.spec
            else {
                panic!("expected a semi/anti spec");
            };
            assert!(count_mode, "{sql}");
            assert_eq!(analyzed_anti, anti, "{sql}");
            assert_eq!(
                output_columns,
                vec!["g".to_string(), "k".to_string()],
                "{sql}"
            );
        }

        // A null-aware predicate keeps membership semantics: every left row is
        // checked on its own, so duplicates are all kept and no count state is
        // needed.
        let analyzed = analyze_multi(
            "select g from src where exists \
             (select 1 from dim where dim.g is not distinct from src.g)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            count_mode,
            output_columns,
            ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert!(!count_mode);
        assert_eq!(output_columns, vec!["g".to_string(), "k".to_string()]);
    }

    #[tokio::test]
    async fn restores_counted_set_operation_joins() {
        let ctx = SessionContext::new();
        for name in ["src", "dim"] {
            let mem = MemTable::try_new(schema(), vec![vec![]]).unwrap();
            ctx.register_table(name, Arc::new(mem)).unwrap();
        }
        for (sql, join_type) in [
            (
                "select g from src intersect all select g from dim",
                JoinType::LeftSemi,
            ),
            (
                "select k, v from src except all select k, v from dim",
                JoinType::LeftAnti,
            ),
            // Both sides read `src`: the planner requalifies them.
            (
                "select g from src intersect all select g from src",
                JoinType::LeftSemi,
            ),
            // Nothing reads the set operation's columns above it.
            (
                "select count(*) from \
                 (select g from src except all select g from dim) t",
                JoinType::LeftAnti,
            ),
        ] {
            let plan = ctx.sql(sql).await.unwrap().logical_plan().clone();
            let plan = ctx.state().optimize(&plan).unwrap();
            assert!(plan_contains_unnest(&plan), "{sql}");
            let restored = restore_set_operation_joins(&plan).unwrap();
            assert!(!plan_contains_unnest(&restored), "{sql}");
            let mut joins = Vec::new();
            restored
                .apply(|node| {
                    if let LogicalPlan::Join(join) = node {
                        joins.push((join.join_type, join.null_equality));
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            assert_eq!(
                joins,
                [(join_type, NullEquality::NullEqualsNull)],
                "{sql}\n{}",
                restored.display_indent()
            );
            assert!(
                !format!("{}", restored.display_indent())
                    .contains("__datafusion_set_operation"),
                "{sql}\n{}",
                restored.display_indent()
            );
        }

        // The distinct variants plan no counts and are left alone.
        let plan = ctx
            .sql("select g from src intersect select g from dim")
            .await
            .unwrap()
            .logical_plan()
            .clone();
        let plan = ctx.state().optimize(&plan).unwrap();
        assert_eq!(restore_set_operation_joins(&plan).unwrap(), plan);
    }

    #[tokio::test]
    async fn rejects_unsafe_set_operations() {
        // The left rows must be unique on the join columns.
        assert!(
            analyze_multi(
                "select g from src intersect select g from dim",
                vec![source_table("src"), source_table("dim")],
            )
            .await
            .is_err()
        );
        // A distinct over extra columns is not the projected distinct.
        assert!(
            analyze_multi(
                "select k from (select distinct k, v from src) t \
                 intersect select k from dim",
                vec![source_table("src"), source_table("dim")],
            )
            .await
            .is_err()
        );
        // A null-aware inner join is not a semi/anti join: it is maintained
        // as a null-safe pair join (a NULL key matches another NULL key).
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v from src a join dim b \
             on a.k is not distinct from b.k",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::Join { null_safe, .. } = analyzed.spec else {
            panic!("expected a null-safe join spec");
        };
        assert!(null_safe);
    }
}
