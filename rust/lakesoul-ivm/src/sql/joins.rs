// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The pair-join analyzer: inner, lookup `LEFT`, pair-keyed left/right/full,
//! cross and the semi/anti arms.

use super::*;

/// The side of a join a column belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

/// An inner join or a semi/anti join.
///
/// The plan is expected to be optimized (EXISTS/IN decorrelated into
/// left-semi/left-anti joins by DataFusion).
pub(super) fn analyze_join(
    join: &Join,
    projection: Option<&Projection>,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    // `INTERSECT`/`EXCEPT` plan as null-aware joins (a NULL row matches a
    // NULL row), and `IS NOT DISTINCT FROM` predicates are null-aware too.
    // The set operations need the per-row match counts and stay in the
    // semi/anti analyzer; a two-source inner or outer join is maintained with
    // null-safe keys, and a uniform null-safe chain (multi-way inner or
    // lookup) follows the plan's per-join markers.  A two-source join with a
    // computed null-safe key is rejected instead of silently producing
    // different rows.
    let null_safe = join.null_equality == NullEquality::NullEqualsNull;
    if null_safe
        && !matches!(
            join.join_type,
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
        )
    {
        return analyze_set_operation(join, projection, tables, request);
    }
    // A correlated scalar subquery plans as a left-semi join against one
    // aggregate row per correlated key.
    if let Some((aggregate, subquery_projection)) = aggregate_input(&join.right) {
        // The correlated `HAVING` form: a semi join between the grouped
        // source and the per-key lookup aggregate.
        if join.join_type == JoinType::LeftSemi
            && let LogicalPlan::Aggregate(left_aggregate) = peel(&join.left)
        {
            return analyze_having_join(
                join,
                left_aggregate,
                aggregate,
                subquery_projection,
                projection,
                tables,
                request,
            );
        }
    }
    if let Some((aggregate, subquery_projection)) = aggregate_input(&join.right) {
        return match join.join_type {
            JoinType::LeftSemi => analyze_correlated_scalar(
                join,
                aggregate,
                subquery_projection,
                projection,
                tables,
                request,
            ),
            JoinType::Left => {
                // A plain left join against a grouped CTE may project several
                // aggregate columns; only a one-value scalar subquery has the
                // left-aggregate shape.  Materialize a multi-column aggregate
                // as a derived step and read it as a normal keyed source.
                let keys = aggregate
                    .group_expr
                    .iter()
                    .map(column_of)
                    .collect::<Option<Vec<_>>>();
                let value_columns = keys.as_ref().map(|keys| {
                    subquery_projection
                        .schema
                        .fields()
                        .iter()
                        .filter(|field| {
                            !field.name().starts_with("__")
                                && !keys.iter().any(|key| key.name == *field.name())
                        })
                        .map(|field| field.name().clone())
                        .collect::<Vec<_>>()
                });
                // Only a one-value scalar subquery has the left-aggregate
                // shape.  A multi-column aggregate (or a projection that
                // never reads the value) is a normal left join against a
                // derived aggregate table.
                let scalar_value = match (&value_columns, projection) {
                    (Some(columns), Some(projection)) if columns.len() == 1 => {
                        let value = &columns[0];
                        let mut reads = 0;
                        for expr in &projection.expr {
                            let _ = strip_alias(expr).apply(|node| {
                                if matches!(node, Expr::Column(column) if column.name == *value) {
                                    reads += 1;
                                }
                                Ok(TreeNodeRecursion::Continue)
                            });
                        }
                        reads >= 1
                    }
                    _ => false,
                };
                if !scalar_value && derived_sourceable(&join.right) {
                    return Err(derived_source_error("a join side", &join.right));
                }
                let Some(projection) = projection else {
                    return Err(unsupported(
                        "a select-list scalar subquery needs its projection",
                    ));
                };
                analyze_left_aggregate(
                    join,
                    aggregate,
                    subquery_projection,
                    projection,
                    tables,
                    request,
                )
            }
            // An inner join against a grouped CTE (a scoping `SELECT DISTINCT`
            // or a per-key aggregate) is a plain join against a derived table,
            // not a correlated scalar subquery.  Materialize the aggregate as
            // a step and let the normal join path read it as a source.
            JoinType::Inner
                if join.filter.is_none() && derived_sourceable(&join.right) =>
            {
                Err(derived_source_error("a join side", &join.right))
            }
            _ => Err(unsupported(
                if subtree_has_distinct_aggregate(&join.right) {
                    "a correlated scalar subquery with a DISTINCT aggregate"
                } else {
                    "a join against an aggregate input (a correlated scalar subquery) \
                 is only maintained as a WHERE comparison or a select-list value"
                },
            )),
        };
    }
    // An external source participates only as the right side of a two-source
    // `LEFT JOIN`; every other shape is a hard error, because an external
    // table has no changelog and could not even be maintained by a Tier-2
    // fallback (a refresh cannot open it).
    if !request.external_sources.is_empty() {
        if join_tree_has_multiple_sources(join) {
            return Err(external_shape_error(
                "an external table is only supported as the right side of a \
                 two-source LEFT JOIN; split the join chain into views",
            ));
        }
        if join.on.is_empty() && join.join_type == JoinType::Inner {
            return Err(external_shape_error(
                "an external table is only supported as the right side of a \
                 LEFT JOIN with equality keys",
            ));
        }
    }
    // Three or more joined tables flatten into one chain: an outer step is a
    // left-deep lookup chain, anything else an inner chain.  A computed
    // select list over the chain is materialized as a derived join first; the
    // outer projection then computes over the derived table.  A 1:N chain
    // carries hidden identity columns, which are internal to the derived
    // step and never become user target columns.
    if join_tree_has_multiple_sources(join)
        && projection.is_some_and(|projection| !is_plain_projection(projection))
    {
        return Err(derived_source_error(
            "a multi-table join with a computed projection",
            &LogicalPlan::Join(join.clone()),
        ));
    }
    if join_tree_has_multiple_sources(join) {
        let null_safe = join_tree_null_safe(join)?;
        if join.join_type != JoinType::Inner
            || join_tree_has_outer_step(&join.left)
            || join_tree_has_outer_step(&join.right)
        {
            return analyze_lookup_chain(join, projection, tables, request, null_safe);
        }
        return analyze_multi_join(join, projection, tables, request, null_safe);
    }
    // `FROM a, b` / `CROSS JOIN` plans as an inner join without an `ON`
    // clause; a residual filter would need a non-equi condition and stays
    // unsupported.
    if join.on.is_empty() && join.join_type == JoinType::Inner {
        // A residual filter is a cross-side predicate over the pair payloads.
        return analyze_cross_join(join, projection, tables, request);
    }
    let left_input = join_input(&join.left, tables)?;
    let right_input = join_input(&join.right, tables)?;
    let left = left_input.table;
    let right = right_input.table;
    let (left_alias, right_alias) =
        (left_input.alias.as_deref(), right_input.alias.as_deref());
    let mut left_filter = left_input.filter.clone();
    let mut right_filter = right_input.filter.clone();
    // An external table can only be the right side of a `LEFT JOIN`.
    let left_external = request.external_sources.contains_key(&left.table_id);
    let right_external = request.external_sources.contains_key(&right.table_id);
    if left_external || (right_external && join.join_type != JoinType::Left) {
        return Err(external_shape_error(
            "an external table is only supported as the right side of a LEFT JOIN",
        ));
    }

    // The equality keys as (left, right) name pairs; differently named keys
    // are supported by the lookup join.  A key that is not a plain column is
    // a rendered expression evaluated on each side (`ON a.x + 1 = b.y`).
    let mut key_pairs = Vec::new();
    let mut expression_pairs: Vec<(String, String)> = Vec::new();
    let mut conditions = Vec::new();
    let mut residual_filters: Vec<Expr> = Vec::new();
    for (left_expr, right_expr) in &join.on {
        match (column_of(left_expr), column_of(right_expr)) {
            (Some(left_column), Some(right_column)) => {
                key_pairs.push((left_column.name.clone(), right_column.name.clone()));
            }
            _ => expression_pairs.push((
                render_expression(left_expr)?,
                render_expression(right_expr)?,
            )),
        }
    }
    if let Some(filter) = &join.filter {
        for conjunct in split_conjunction(filter) {
            if let Some((first, second)) = equi_columns(conjunct) {
                let first_side = side_of(first, left_alias, right_alias, left, right);
                let second_side = side_of(second, left_alias, right_alias, left, right);
                let (left_column, right_column) = match (first_side, second_side) {
                    (Some(Side::Left), Some(Side::Right)) => (first, second),
                    (Some(Side::Right), Some(Side::Left)) => (second, first),
                    _ => {
                        return Err(unsupported(
                            "join conditions between the same side are not supported",
                        ));
                    }
                };
                if null_safe {
                    // The extracted `=` keeps its strict (NULL-rejecting)
                    // semantics; the maintained join compares every key
                    // null-safely, so this shape is rejected instead of
                    // silently matching more rows.
                    return Err(unsupported(
                        "a null-safe join with an extra equality condition in \
                         the residual filter is not supported",
                    ));
                }
                key_pairs.push((left_column.name.clone(), right_column.name.clone()));
            } else if let Expr::IsNotTrue(inner) = conjunct {
                // `(x op y) IS NOT TRUE`: the match condition of an `ALL`
                // quantifier (a false or unknown comparison disqualifies the
                // left row).
                let (left_column, right_column, op) =
                    column_compare(inner, left_alias, right_alias, left, right)?;
                conditions.push(SemiAntiCondition {
                    left_column,
                    right_column,
                    op,
                    is_not_true: true,
                });
            } else if let Ok((left_column, right_column, op)) =
                column_compare(conjunct, left_alias, right_alias, left, right)
            {
                conditions.push(SemiAntiCondition {
                    left_column,
                    right_column,
                    op,
                    is_not_true: false,
                });
            } else {
                // A general residual predicate (for example the disjunction
                // of branch filters the optimizer leaves on the join) is
                // evaluated by the pair join over materialized columns.
                validate_filter(conjunct)?;
                residual_filters.push(conjunct.clone());
            }
        }
    }
    if key_pairs.is_empty() && expression_pairs.is_empty() {
        // A theta semi/anti join (the maintained `x op ANY/ALL` quantifiers)
        // has no equality key at all: the condition is the whole predicate.
        let theta_semi_anti = !conditions.is_empty()
            && matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
        if !theta_semi_anti {
            return Err(unsupported("join without an equality key"));
        }
    }
    if null_safe && !expression_pairs.is_empty() {
        // A computed key would be compared null-safely too; only plain
        // columns are maintained for now.
        return Err(unsupported(
            "a null-safe join needs plain columns as its keys",
        ));
    }
    key_pairs.sort();
    key_pairs.dedup();
    let mut join_keys = key_pairs
        .iter()
        .map(|(left, _)| left.clone())
        .collect::<Vec<_>>();
    let mut right_keys = key_pairs
        .iter()
        .map(|(_, right)| right.clone())
        .collect::<Vec<_>>();
    let mut key_exprs = JoinKeyExprs::default();
    if !expression_pairs.is_empty() {
        // `key_exprs` is positional over `join_keys`: the plain keys that come
        // first get an empty entry.
        let plain = join_keys.len();
        let mut left_exprs = vec![String::new(); plain];
        let mut right_exprs = vec![String::new(); plain];
        for (index, (left_expr, right_expr)) in expression_pairs.iter().enumerate() {
            let (left_type, _) =
                crate::runtime::expression_type(&left.schema, left_expr)?;
            let (right_type, _) =
                crate::runtime::expression_type(&right.schema, right_expr)?;
            if left_type != right_type {
                return Err(unsupported(format!(
                    "join key expressions {left_expr:?} and {right_expr:?} have different types"
                )));
            }
            let name = join_key_expression_name(index);
            join_keys.push(name.clone());
            right_keys.push(name);
            left_exprs.push(left_expr.clone());
            right_exprs.push(right_expr.clone());
        }
        key_exprs = JoinKeyExprs {
            left: left_exprs,
            right: right_exprs,
        };
    }
    let same_names = join_keys == right_keys;

    match join.join_type {
        JoinType::Inner => {
            // A computed select list is materialized as a derived join
            // first; the outer projection then computes over the derived
            // table.  The derived step keeps every join column the
            // projection reads.
            if projection.is_some_and(|projection| !is_plain_projection(projection)) {
                return Err(derived_source_error(
                    "a join with a computed output",
                    &LogicalPlan::Join(join.clone()),
                ));
            }
            // Differently named keys join on both names but output the left
            // ones; the right key column is not an output key name.
            let key_names = join_keys.clone();
            let payloads = match projection {
                Some(projection) => join_payloads(
                    Some(projection),
                    left_alias,
                    right_alias,
                    left,
                    right,
                    &join_keys,
                    &right_keys,
                    false,
                    &key_names,
                )?,
                // The optimizer drops the projection when the pruned join
                // output is exactly the select list.
                None => join_payloads_from_fields(
                    &join.schema,
                    left_alias,
                    right_alias,
                    left,
                    right,
                    &join_keys,
                    &right_keys,
                    false,
                    None,
                    &key_names,
                )?,
            };
            let right_keys = if same_names { Vec::new() } else { right_keys };
            // A single-sided inner join whose right side is keyed by something
            // other than the join keys is a pair join: several matches
            // duplicate the left row, which the semi shape a membership test
            // compiles to cannot express.  The right row identity becomes the
            // right payload, so its pairs stay apart.
            let effective_right_keys = if right_keys.is_empty() {
                &join_keys
            } else {
                &right_keys
            };
            let right_is_keyed = right.primary_keys.len() == effective_right_keys.len()
                && right
                    .primary_keys
                    .iter()
                    .all(|key| effective_right_keys.contains(key));
            let mut payloads = payloads;
            let mut cross_residuals = Vec::new();
            for residual in &residual_filters {
                let (uses_left, uses_right) =
                    expression_sides(residual, left_alias, right_alias, left, right)?;
                if !uses_left || !uses_right {
                    let rendered = render_filter(residual)?;
                    if uses_right && !uses_left {
                        right_filter =
                            Some(combine_filter(right_filter.take(), rendered));
                    } else {
                        left_filter = Some(combine_filter(left_filter.take(), rendered));
                    }
                    continue;
                }
                materialize_residual_pair_columns(
                    residual,
                    left_alias,
                    right_alias,
                    left,
                    right,
                    &join_keys,
                    effective_right_keys,
                    &key_exprs,
                    &mut payloads,
                )?;
                cross_residuals.push(residual.clone());
            }
            let synthetic = if payloads.left_count > 0
                && payloads.right_count == 0
                && !right_is_keyed
            {
                right
                    .primary_keys
                    .iter()
                    .find(|key| !effective_right_keys.contains(key))
                    .or_else(|| right.primary_keys.first())
                    .cloned()
            } else {
                None
            };
            if let Some(column) = synthetic {
                payloads.push(Side::Right, column, "right_value".to_string());
            }
            // The mirror shape - the select list takes only the right side -
            // is a pair join too: the left row identity becomes the left
            // payload, so several matches keep their pairs apart.
            let synthetic_left = if payloads.left_count == 0
                && payloads.right_count > 0
                && !left.primary_keys.is_empty()
            {
                left.primary_keys
                    .iter()
                    .find(|key| !join_keys.contains(key))
                    .or_else(|| left.primary_keys.first())
                    .cloned()
            } else {
                None
            };
            if let Some(column) = synthetic_left {
                payloads.push(Side::Left, column, "left_value".to_string());
            }
            // One payload per side keeps the compact `left_value` /
            // `right_value` shape; anything else materializes the selected
            // columns under their select names.  A non-equality condition over
            // a column the select list does not carry materializes that column
            // as a hidden payload too, so the pair filter can compare it.
            let compact = cross_residuals.is_empty()
                && payloads.left_count == 1
                && payloads.right_count == 1
                && conditions.iter().all(|condition| {
                    pair_compatible(
                        condition,
                        payloads.left_value.as_deref().expect("one left payload"),
                        payloads.right_value.as_deref().expect("one right payload"),
                    )
                });
            let (left_value, right_value, output_columns, pair_filter, payload_names) =
                if compact {
                    let left_value =
                        payloads.left_value.clone().expect("one left payload");
                    let right_value =
                        payloads.right_value.clone().expect("one right payload");
                    let pair_filter = render_pair_conditions(
                        &conditions,
                        &left_value,
                        &right_value,
                        "inner join",
                    )?;
                    let names =
                        compact_payload_names(&payloads, &left_value, &right_value);
                    (left_value, right_value, Vec::new(), pair_filter, names)
                } else {
                    if payloads.left_count == 0 || payloads.right_count == 0 {
                        // A single-sided inner join is a membership test: with
                        // the right side keyed by the join keys the match is
                        // unique, so the view is exactly the left rows that
                        // have one - the semi shape, which the semi/anti view
                        // already maintains.
                        if payloads.left_count > 0 && right_is_keyed {
                            let mut output_columns = semi_anti_output_columns(
                                join,
                                projection,
                                left_alias,
                                right_alias,
                                left,
                                right,
                            )?;
                            // As in the plain semi/anti path: the MV is keyed
                            // by the left primary key, which a membership
                            // projection may not carry.
                            for key in &left.primary_keys {
                                if !output_columns.contains(key) {
                                    output_columns.push(key.clone());
                                }
                            }
                            return Ok(ViewSpec::SemiAnti {
                                view_id: request.view_id.clone(),
                                left_table_id: left.table_id.clone(),
                                right_table_id: right.table_id.clone(),
                                mv_table_id: request.mv_table_id.clone(),
                                join_keys: join_keys.clone(),
                                conditions,
                                output_columns,
                                anti: false,
                                left_filter,
                                right_filter,
                                null_safe: false,
                                count_mode: false,
                                right_aggregate: None,
                                right_keys: right_keys.clone(),
                                match_predicate: None,
                            });
                        }
                        return Err(unsupported(
                            "a join view needs at least one column from each side",
                        ));
                    }
                    let left_value =
                        payloads.left_value.clone().expect("one left payload");
                    let right_value =
                        payloads.right_value.clone().expect("one right payload");
                    let mut output_columns = payloads.output_columns;
                    materialize_condition_columns(&mut output_columns, &conditions);
                    uniquify_wide_output_names(&mut output_columns, &key_names);
                    check_wide_output_names(&output_columns, &key_names)?;
                    let mut pair_filters = Vec::new();
                    if let Some(conditions_filter) = render_wide_pair_conditions(
                        &conditions,
                        &output_columns,
                        "inner join",
                    )? {
                        pair_filters.push(conditions_filter);
                    }
                    for residual in &cross_residuals {
                        pair_filters.push(render_residual_pair_filter(
                            residual,
                            left_alias,
                            right_alias,
                            left,
                            right,
                            &join_keys,
                            effective_right_keys,
                            &key_exprs,
                            &output_columns,
                        )?);
                    }
                    let pair_filter = if pair_filters.is_empty() {
                        None
                    } else {
                        Some(pair_filters.join(" AND "))
                    };
                    (
                        left_value,
                        right_value,
                        output_columns,
                        pair_filter,
                        Vec::new(),
                    )
                };
            Ok(ViewSpec::Join {
                view_id: request.view_id.clone(),
                left_table_id: left.table_id.clone(),
                right_table_id: right.table_id.clone(),
                output_table_id: request.mv_table_id.clone(),
                join_keys,
                right_keys,
                key_exprs,
                left_value,
                right_value,
                output_columns,
                payload_names,
                left_filter,
                right_filter,
                pair_filter,
                null_safe,
                state_table_id: None,
            })
        }
        JoinType::Left => {
            if !conditions.is_empty() || !residual_filters.is_empty() {
                return Err(unsupported("left join with non-equality conditions"));
            }
            if right_external {
                return analyze_external_join(
                    join,
                    projection,
                    left,
                    right,
                    left_alias,
                    right_alias,
                    join_keys,
                    right_keys,
                    &key_exprs,
                    left_filter,
                    right_filter,
                    request,
                );
            }
            if let Some(projection) = projection
                && keys_are_primary(right, &right_keys, &key_exprs.right)
                && projection_reads_only_side(
                    projection,
                    Side::Left,
                    left_alias,
                    right_alias,
                    left,
                    right,
                )
            {
                return single_sided_outer_join_row(
                    projection, &join.left, tables, request,
                );
            }
            if projection.is_some_and(|projection| !is_plain_projection(projection)) {
                return Err(derived_source_error(
                    "a left join with a computed output",
                    &LogicalPlan::Join(join.clone()),
                ));
            }
            analyze_outer_join(
                "LEFT",
                &join.schema,
                projection,
                left,
                right,
                left_alias,
                right_alias,
                join_keys,
                right_keys,
                &key_exprs,
                left_filter,
                right_filter,
                null_safe,
                request,
            )
        }
        JoinType::Right => {
            if !conditions.is_empty() || !residual_filters.is_empty() {
                return Err(unsupported("right join with non-equality conditions"));
            }
            if let Some(projection) = projection
                && keys_are_primary(left, &join_keys, &key_exprs.left)
                && projection_reads_only_side(
                    projection,
                    Side::Right,
                    left_alias,
                    right_alias,
                    left,
                    right,
                )
            {
                return single_sided_outer_join_row(
                    projection,
                    &join.right,
                    tables,
                    request,
                );
            }
            if projection.is_some_and(|projection| !is_plain_projection(projection)) {
                return Err(derived_source_error(
                    "a right join with a computed output",
                    &LogicalPlan::Join(join.clone()),
                ));
            }
            // `A RIGHT JOIN B` keeps every row of `B`, i.e. `B LEFT JOIN A`;
            // the swapped sides swap their key names too.
            analyze_outer_join(
                "RIGHT",
                &join.schema,
                projection,
                right,
                left,
                right_alias,
                left_alias,
                right_keys,
                join_keys,
                &JoinKeyExprs {
                    left: key_exprs.right.clone(),
                    right: key_exprs.left.clone(),
                },
                right_filter,
                left_filter,
                null_safe,
                request,
            )
        }
        JoinType::Full => {
            if !conditions.is_empty() || !residual_filters.is_empty() {
                return Err(unsupported("full join with non-equality conditions"));
            }
            if left.primary_keys.is_empty() || right.primary_keys.is_empty() {
                return Err(unsupported("FULL JOIN needs a primary key on both sources"));
            }
            if projection.is_some_and(|projection| !is_plain_projection(projection)) {
                return Err(derived_source_error(
                    "a full join with a computed output",
                    &LogicalPlan::Join(join.clone()),
                ));
            }
            let right_keys = if same_names { Vec::new() } else { right_keys };
            // The preserved left join key is the output key column; a padded
            // right key is materialized under a distinct name when selected.
            let key_names = join_keys.clone();
            let right_key_list = if right_keys.is_empty() {
                &join_keys
            } else {
                &right_keys
            };
            let payloads = match projection {
                Some(projection) => join_payloads(
                    Some(projection),
                    left_alias,
                    right_alias,
                    left,
                    right,
                    &join_keys,
                    right_key_list,
                    true,
                    &key_names,
                )?,
                None => join_payloads_from_fields(
                    &join.schema,
                    left_alias,
                    right_alias,
                    left,
                    right,
                    &join_keys,
                    right_key_list,
                    true,
                    request.referenced_columns.as_ref(),
                    &key_names,
                )?,
            };
            let (left_value, right_value, output_columns, payload_names) =
                compact_or_wide(payloads, &key_names, "FULL JOIN")?;
            Ok(ViewSpec::FullJoin {
                identity_column: false,
                view_id: request.view_id.clone(),
                left_table_id: left.table_id.clone(),
                right_table_id: right.table_id.clone(),
                output_table_id: request.mv_table_id.clone(),
                join_keys,
                right_keys,
                key_exprs: key_exprs.clone(),
                left_value,
                right_value,
                output_columns,
                payload_names,
                left_filter,
                right_filter,
                null_safe,
            })
        }
        JoinType::LeftSemi | JoinType::LeftAnti => {
            if !residual_filters.is_empty() {
                return Err(unsupported(
                    "a semi/anti join with a general residual condition",
                ));
            }
            let mut output_columns = semi_anti_output_columns(
                join,
                projection,
                left_alias,
                right_alias,
                left,
                right,
            )?;
            // A `SELECT *` over a derived step also sees the step's
            // internal bookkeeping columns; they are not user output.  The
            // left keys are retained unconditionally: after the left side
            // materializes as a step, its (aliased) keys are the MV's
            // identity even when this semi join is the top-level view.
            output_columns.retain(|column| {
                column != crate::runtime::IVM_ROW_KINDS_COLUMN
                    && column != crate::runtime::IVM_EPOCH_COLUMN
            });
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
                conditions,
                output_columns,
                anti: join.join_type == JoinType::LeftAnti,
                left_filter,
                right_filter,
                null_safe: false,
                count_mode: false,
                right_aggregate: None,
                right_keys: if same_names { Vec::new() } else { right_keys },
                match_predicate: None,
            })
        }
        other => Err(unsupported(format!("join type {other:?}"))),
    }
}

/// The table of one join input, plus its alias when it has one.
/// A `CROSS JOIN` of two keyed sources: every pair of rows, keyed by both row
/// identities.
/// The left columns a semi/anti join materializes: the plain left columns the
/// projection selects, or the left input's schema when the optimizer pruned
/// the projection away.
/// The aggregate node and its projection of a join input that is a derived
/// aggregate (`SubqueryAlias -> Projection -> Aggregate`).
/// Whether an expression is a `DISTINCT` aggregate.
pub(super) fn is_distinct_aggregate(expr: &Expr) -> bool {
    matches!(expr, Expr::AggregateFunction(function) if function.params.distinct)
}

/// Whether a plan's subtree contains a `DISTINCT` aggregate, either written
/// directly or in the dedup group-by the optimizer splits a lone `DISTINCT`
/// aggregate into (an aggregate with no aggregate functions feeding the
/// aggregate that consumes its output).
pub(super) fn subtree_has_distinct_aggregate(plan: &LogicalPlan) -> bool {
    fn walk(plan: &LogicalPlan, under_aggregate: bool) -> bool {
        if let LogicalPlan::Aggregate(aggregate) = plan {
            if aggregate.aggr_expr.iter().any(is_distinct_aggregate)
                || (under_aggregate && aggregate.aggr_expr.is_empty())
            {
                return true;
            }
            return walk(&aggregate.input, true);
        }
        plan.inputs()
            .iter()
            .any(|input| walk(input, under_aggregate))
    }
    walk(plan, false)
}

/// The projection expression of a scalar subquery's value: the output that is
/// not a correlated key or a decorrelation helper column.
pub(super) fn scalar_value_expression<'a>(
    projection: &'a Projection,
    keys: &[String],
) -> Option<&'a Expr> {
    projection
        .schema
        .fields()
        .iter()
        .zip(&projection.expr)
        .find(|(field, _)| {
            !field.name().starts_with("__") && !keys.contains(field.name())
        })
        .map(|(_, expr)| expr)
}

/// The alias-free expression of a projection column.
pub(super) fn strip_alias(expr: &Expr) -> &Expr {
    let mut inner = expr;
    while let Expr::Alias(alias) = inner {
        inner = &alias.expr;
    }
    inner
}

/// The SQL call of a scalar subquery's value (the expression over the
/// aggregate calls) and its predicate form (the same expression over the
/// aggregate output columns, qualified by the subquery alias).  DataFusion's
/// decorrelated projection references the aggregate outputs by name.
pub(super) fn scalar_value_forms(
    value: &Expr,
    aggregate: &Aggregate,
    qualifier: Option<&TableReference>,
) -> Result<(String, Expr)> {
    let calls = aggregate
        .aggr_expr
        .iter()
        .map(|expr| (expr.schema_name().to_string(), expr.clone()))
        .collect::<HashMap<_, _>>();
    let call = value
        .clone()
        .transform_down(|node| match &node {
            Expr::Column(column) if calls.contains_key(&column.name) => {
                Ok(Transformed::yes(calls[&column.name].clone()))
            }
            _ => Ok(Transformed::no(node)),
        })
        .map_err(|error| unsupported(format!("a scalar subquery value {error}")))?
        .data;
    let reference = value
        .clone()
        .transform_down(|node| match &node {
            Expr::Column(column) if calls.contains_key(&column.name) => {
                Ok(Transformed::yes(Expr::Column(Column::new(
                    qualifier.cloned(),
                    column.name.clone(),
                ))))
            }
            _ => Ok(Transformed::no(node)),
        })
        .map_err(|error| unsupported(format!("a scalar subquery value {error}")))?
        .data;
    Ok((render_expression(&call)?, reference))
}

/// Whether the value expression reads COUNT aggregates only.  A key without
/// rows counts zero, not NULL, so a per-key semi/left join cannot express it
/// unless a NULL-producing aggregate dominates the expression.
pub(super) fn counts_only(value: &Expr, aggregate: &Aggregate) -> bool {
    let mut has_aggregate = false;
    let mut only_counts = true;
    for expr in &aggregate.aggr_expr {
        let name = expr.schema_name().to_string();
        let referenced = value
            .exists(|node| {
                Ok(matches!(node, Expr::Column(column) if column.name == name))
            })
            .unwrap_or(false);
        if !referenced {
            continue;
        }
        has_aggregate = true;
        if !matches!(expr, Expr::AggregateFunction(function)
            if function.func.name().eq_ignore_ascii_case("count"))
        {
            only_counts = false;
        }
    }
    has_aggregate && only_counts
}

fn aggregate_input(plan: &LogicalPlan) -> Option<(&Aggregate, &Projection)> {
    let plan = peel(plan);
    let LogicalPlan::Projection(projection) = plan else {
        return None;
    };
    let inner = peel(&projection.input);
    let LogicalPlan::Aggregate(aggregate) = inner else {
        return None;
    };
    Some((aggregate, projection))
}

/// A correlated scalar subquery: `WHERE v OP (SELECT AGG(w) FROM dim u WHERE
/// u.k = s.k)` is maintained as a semi join against one aggregate row per
/// correlated key.
fn analyze_correlated_scalar(
    join: &Join,
    aggregate: &Aggregate,
    subquery_projection: &Projection,
    projection: Option<&Projection>,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    if subtree_has_distinct_aggregate(&join.right) {
        return Err(unsupported(
            "a correlated scalar subquery with a DISTINCT aggregate",
        ));
    }
    validate_decimal_accumulators(aggregate)?;
    // The correlated keys are the aggregate's group columns.
    let mut right_keys = Vec::new();
    for expr in &aggregate.group_expr {
        let column = column_of(expr).ok_or_else(|| {
            unsupported("a correlated scalar subquery needs plain key columns")
        })?;
        right_keys.push(column.name.clone());
    }
    if right_keys.is_empty() {
        return Err(unsupported("an uncorrelated scalar subquery"));
    }
    // The subquery returns one column: the projection field that is not a key.
    let mut aggregate_columns = Vec::new();
    for field in subquery_projection.schema.fields() {
        if !right_keys.contains(field.name()) {
            aggregate_columns.push(field.name().clone());
        }
    }
    if aggregate_columns.len() != 1 {
        return Err(unsupported("a scalar subquery must return one column"));
    }
    // A value computed from several aggregates is materialized as one
    // expression per key (only COUNT-only values need an empty-set default a
    // per-key join cannot express).
    let value_expression = scalar_value_expression(subquery_projection, &right_keys)
        .ok_or_else(|| {
            unsupported("a scalar subquery must return one aggregate value")
        })?;
    let value_expression = strip_alias(value_expression);
    let several = aggregate.aggr_expr.len() > 1;
    if several && counts_only(value_expression, aggregate) {
        return Err(unsupported(
            "a scalar subquery over several COUNT aggregates is not \
             maintained (a key without rows counts zero)",
        ));
    }
    // The join pairs the correlated keys.  An equality against the
    // aggregate value (Q02's `cost = min(cost)`) decorrelates into the ON
    // clause instead of the residual filter; fold those into the match
    // predicate.
    let mut join_keys = Vec::new();
    let mut on_right_keys = Vec::new();
    let mut right_qualifier = None;
    let mut value_pairs: Vec<(Expr, Expr)> = Vec::new();
    for (left_expr, right_expr) in &join.on {
        let left_column = column_of(left_expr)
            .ok_or_else(|| unsupported("a scalar-subquery key must be a column"))?;
        let right_column = column_of(right_expr)
            .ok_or_else(|| unsupported("a scalar-subquery key must be a column"))?;
        if right_column.relation.is_some() {
            right_qualifier = right_column.relation.clone();
        }
        if right_keys.contains(&right_column.name) {
            join_keys.push(left_column.name.clone());
            on_right_keys.push(right_column.name.clone());
        } else {
            value_pairs.push((left_expr.clone(), right_expr.clone()));
        }
    }
    if join_keys.is_empty() {
        return Err(unsupported("a scalar subquery needs a correlated key"));
    }
    let mut conjuncts: Vec<Expr> = Vec::new();
    if let Some(filter) = &join.filter {
        conjuncts.push(filter.clone());
    }
    for (left_expr, right_expr) in value_pairs {
        conjuncts.push(Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(
            Box::new(left_expr),
            datafusion::logical_expr::Operator::Eq,
            Box::new(right_expr),
        )));
    }
    let filter = conjuncts
        .into_iter()
        .reduce(|left, right| left.and(right))
        .ok_or_else(|| unsupported("a scalar subquery comparison needs a filter"))?;
    let mut sorted_group = right_keys.clone();
    sorted_group.sort();
    sorted_group.dedup();
    let mut sorted_on = on_right_keys;
    sorted_on.sort();
    sorted_on.dedup();
    if sorted_group != sorted_on {
        return Err(unsupported(
            "a scalar subquery correlated on keys other than its grouping",
        ));
    }
    let left_input = join_input(&join.left, tables)?;
    let right_input = join_input(&aggregate.input, tables)?;
    let left = left_input.table;
    let right = right_input.table;
    let (left_alias, right_alias) =
        (left_input.alias.as_deref(), right_input.alias.as_deref());
    let (value_call, value_reference) =
        scalar_value_forms(value_expression, aggregate, right_qualifier.as_ref())?;
    // Even a single aggregate can be wrapped by a computed expression in the
    // subquery projection (Q17's `0.2 * avg(l_quantity)`); materialize the
    // whole projection value, not just the raw aggregate call.
    let call = value_call;
    let predicate = render_match_predicate(
        &filter,
        &aggregate_columns,
        right_qualifier.as_ref(),
        Some(&value_reference),
    )?;
    let mut output_columns =
        semi_anti_output_columns(join, projection, left_alias, right_alias, left, right)?;
    // The MV is keyed by the left primary key; a decorrelated projection
    // may not carry it (the outer aggregate reads only the measure
    // columns), and after the left side materializes as a step its
    // (aliased) keys are the identity even for a top-level semi view.
    // Bookkeeping columns the left schema happens to carry are not output
    // columns: the MV schema adds its own.
    output_columns.retain(|column| {
        column != crate::runtime::IVM_ROW_KINDS_COLUMN
            && column != crate::runtime::IVM_EPOCH_COLUMN
    });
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
        anti: false,
        left_filter: left_input.filter.clone(),
        right_filter: right_input.filter.clone(),
        null_safe: false,
        count_mode: false,
        right_aggregate: Some(call),
        right_keys,
        match_predicate: Some(predicate),
    })
}

/// The guarded COUNT comparison DataFusion decorrelates for the COUNT family:
/// a comparison against `CASE WHEN guard IS NULL THEN 0 ELSE count(...) END`
/// (the aggregate of no rows).  The rewrite returns the predicate with the
/// CASE evaluated over the maintained aggregate column — a key without
/// aggregate rows pads it with NULL, so the empty-set branch still fires —
/// plus the aggregate output column the predicate refers to.
fn rewrite_count_guard(predicate: &Expr) -> Option<(Expr, String)> {
    let mut aggregate_column: Option<String> = None;
    let rewritten = predicate
        .clone()
        .transform_down(|node| {
            if aggregate_column.is_some() {
                return Ok(Transformed::no(node));
            }
            let Expr::Case(case) = &node else {
                return Ok(Transformed::no(node));
            };
            if case.expr.is_some() || case.when_then_expr.len() != 1 {
                return Ok(Transformed::no(node));
            }
            let (when, then) = &case.when_then_expr[0];
            let Some(else_expr) = case.else_expr.as_deref() else {
                return Ok(Transformed::no(node));
            };
            // `CASE WHEN guard IS NULL THEN 0 ELSE count END` and its mirrored
            // `CASE WHEN guard IS NOT NULL THEN count ELSE 0 END`.
            let (guard, empty, value) = match (when.as_ref(), then.as_ref(), else_expr) {
                (Expr::IsNull(guard), Expr::Literal(empty, _), Expr::Column(value)) => {
                    (guard, empty, value)
                }
                (
                    Expr::IsNotNull(guard),
                    Expr::Column(value),
                    Expr::Literal(empty, _),
                ) => (guard, empty, value),
                _ => return Ok(Transformed::no(node)),
            };
            if !matches!(guard.as_ref(), Expr::Column(_)) {
                return Ok(Transformed::no(node));
            }
            aggregate_column = Some(value.name.clone());
            let aggregate = Expr::Column(Column::from_name(IVM_RIGHT_AGG_COLUMN));
            Ok(Transformed::yes(Expr::Case(Case::new(
                None,
                vec![(
                    Box::new(Expr::IsNull(Box::new(aggregate.clone()))),
                    Box::new(Expr::Literal(empty.clone(), None)),
                )],
                Some(Box::new(aggregate)),
            ))))
        })
        .ok()?
        .data;
    aggregate_column.map(|column| (rewritten, column))
}

/// The aggregate call of a guarded COUNT comparison, the group keys that pair
/// with the correlated keys, and the plan the aggregate reads.
///
/// `COUNT(DISTINCT x)` decorrelates into a two-level aggregate (a dedup
/// aggregate under the counting one) with an always-true group guard; the
/// guard is dropped here and the counting argument resolved back to the
/// distinct expression.
fn resolve_count_aggregate<'a>(
    aggregate: &'a Aggregate,
    subquery_projection: &'a Projection,
    aggregate_column: &str,
) -> Result<Option<(String, Vec<String>, &'a LogicalPlan)>> {
    if aggregate.aggr_expr.len() != 1 {
        return Err(unsupported("a scalar subquery with several aggregates"));
    }
    if subquery_projection
        .schema
        .field_with_name(None, aggregate_column)
        .is_err()
    {
        return Ok(None);
    }
    let mut group_names = Vec::new();
    for expr in &aggregate.group_expr {
        let Some(column) = column_of(expr) else {
            return Ok(None);
        };
        group_names.push(column.name.clone());
    }
    let mut right_plan: &LogicalPlan = &aggregate.input;
    let mut call = None;
    if let LogicalPlan::Projection(inner_projection) = peel(&aggregate.input)
        && let LogicalPlan::Aggregate(dedup) = peel(&inner_projection.input)
    {
        let Expr::AggregateFunction(function) = &aggregate.aggr_expr[0] else {
            return Ok(None);
        };
        let Some(argument) = function.params.args.first().and_then(column_of) else {
            return Ok(None);
        };
        let Some(distinct) = dedup
            .group_expr
            .iter()
            .find(|expr| expr.schema_name().to_string() == argument.name)
        else {
            return Ok(None);
        };
        let distinct = match distinct {
            Expr::Alias(alias) => &alias.expr,
            other => other,
        };
        call = Some(format!("count(distinct {})", render_expression(distinct)?));
        // Drop the always-true group guard of the rewrite.
        for expr in &inner_projection.expr {
            if let Expr::Alias(alias) = expr
                && matches!(
                    alias.expr.as_ref(),
                    Expr::Literal(ScalarValue::Boolean(Some(true)), _)
                )
            {
                group_names.retain(|name| name != &alias.name);
            }
        }
        right_plan = &dedup.input;
    }
    let call = match call {
        Some(call) => call,
        None => render_expression(&aggregate.aggr_expr[0])?,
    };
    Ok(Some((call, group_names, right_plan)))
}

/// A correlated COUNT-family comparison: DataFusion wraps the aggregate in an
/// empty-set guard, so the shape arrives as a filter above a projection above
/// a left-semi join.  The maintained view is the same semi join as the plain
/// correlated scalar, with the guard evaluated over the aggregate column.
pub(super) fn try_analyze_guarded_count(
    projection: Option<&Projection>,
    filter: &Filter,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<Option<ViewSpec>> {
    let Some((predicate, aggregate_column)) = rewrite_count_guard(&filter.predicate)
    else {
        return Ok(None);
    };
    let mut node = peel(&filter.input);
    if let LogicalPlan::Projection(mid) = node
        && is_plain_projection(mid)
    {
        node = peel(&mid.input);
    }
    let LogicalPlan::Join(join) = node else {
        return Ok(None);
    };
    // The decorrelated plan is a left join with the guarded comparison left
    // in the filter above it; a semi join with the comparison pushed into its
    // filter is the same shape (and the plain correlated scalar's).
    if join.filter.is_some()
        || !matches!(join.join_type, JoinType::Left | JoinType::LeftSemi)
    {
        return Ok(None);
    }
    let Some((aggregate, subquery_projection)) = aggregate_input(&join.right) else {
        return Ok(None);
    };
    let Some((call, group_names, right_plan)) =
        resolve_count_aggregate(aggregate, subquery_projection, &aggregate_column)?
    else {
        return Ok(None);
    };
    let mut join_keys = Vec::new();
    let mut on_right_keys = Vec::new();
    let mut right_qualifier = None;
    for (left_expr, right_expr) in &join.on {
        let left_column = column_of(left_expr)
            .ok_or_else(|| unsupported("a scalar-subquery key must be a column"))?;
        let right_column = column_of(right_expr)
            .ok_or_else(|| unsupported("a scalar-subquery key must be a column"))?;
        join_keys.push(left_column.name.clone());
        on_right_keys.push(right_column.name.clone());
        if right_column.relation.is_some() {
            right_qualifier = right_column.relation.clone();
        }
    }
    if join_keys.is_empty() {
        return Err(unsupported("a scalar subquery needs a correlated key"));
    }
    let mut sorted_group = group_names.clone();
    sorted_group.sort();
    sorted_group.dedup();
    let mut sorted_on = on_right_keys.clone();
    sorted_on.sort();
    sorted_on.dedup();
    if sorted_group != sorted_on {
        return Err(unsupported(
            "a scalar subquery correlated on keys other than its grouping",
        ));
    }
    let left_input = join_input(&join.left, tables)?;
    let right_input = join_input(right_plan, tables)?;
    let left = left_input.table;
    let right = right_input.table;
    let (left_alias, right_alias) =
        (left_input.alias.as_deref(), right_input.alias.as_deref());
    let predicate = render_match_predicate(
        &predicate,
        &[aggregate_column],
        right_qualifier.as_ref(),
        None,
    )?;
    let output_columns =
        semi_anti_output_columns(join, projection, left_alias, right_alias, left, right)?;
    Ok(Some(ViewSpec::SemiAnti {
        view_id: request.view_id.clone(),
        left_table_id: left.table_id.clone(),
        right_table_id: right.table_id.clone(),
        mv_table_id: request.mv_table_id.clone(),
        join_keys,
        conditions: Vec::new(),
        output_columns,
        anti: false,
        left_filter: left_input.filter.clone(),
        right_filter: right_input.filter.clone(),
        null_safe: false,
        count_mode: false,
        right_aggregate: Some(call),
        right_keys: on_right_keys,
        match_predicate: Some(predicate),
    }))
}

/// The aggregate column of DataFusion's scalar-COUNT plan, if `expr` is the
/// `CASE WHEN <subquery>.__always_true IS NULL THEN 0 ELSE <aggregate> END`
/// the decorrelation builds: the else branch is the aggregate's output.
/// Whether a group key of the outer aggregate is the literal-true guard the
/// `COUNT(DISTINCT)` rewrite adds (named by the projection between the two
/// aggregate levels).
fn is_literal_guard_group(plan: &LogicalPlan, key: &str) -> bool {
    let LogicalPlan::Projection(projection) = peel(plan) else {
        return false;
    };
    projection.expr.iter().any(|expr| {
        let mut inner = expr;
        let mut name = None;
        while let Expr::Alias(alias) = inner {
            if name.is_none() {
                name = Some(alias.name.clone());
            }
            inner = &alias.expr;
        }
        name.as_deref() == Some(key)
            && matches!(inner, Expr::Literal(ScalarValue::Boolean(Some(true)), _))
    })
}

fn scalar_count_value(expr: &Expr) -> Option<&Column> {
    let Expr::Case(case) = expr else {
        return None;
    };
    if case.expr.is_some() || case.when_then_expr.len() != 1 {
        return None;
    }
    let (when, then) = &case.when_then_expr[0];
    let Expr::IsNull(marker) = &**when else {
        return None;
    };
    let Expr::Column(marker) = &**marker else {
        return None;
    };
    if marker.name != "__always_true" || !matches!(&**then, Expr::Literal(..)) {
        return None;
    }
    match case.else_expr.as_deref()? {
        Expr::Column(column) => Some(column),
        _ => None,
    }
}

/// A select-list correlated scalar subquery: `SELECT k, (SELECT AGG(w) FROM
/// dim u WHERE u.k = s.k) AS m FROM src s` is maintained as a left join
/// against one aggregate row per correlated key.
fn analyze_left_aggregate(
    join: &Join,
    aggregate: &Aggregate,
    subquery_projection: &Projection,
    projection: &Projection,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    if join.filter.is_some() {
        return Err(unsupported(
            "a select-list scalar subquery with a residual condition",
        ));
    }
    // DataFusion plans `count(DISTINCT ..)` as two aggregate levels (a dedup
    // aggregate, a literal guard group key, then the count); the maintained
    // subquery is `count(distinct x)` over the dedup input.
    let mut right_plan: &LogicalPlan = &aggregate.input;
    let mut distinct_expression = None;
    if subtree_has_distinct_aggregate(&join.right) {
        let mut detected = None;
        if aggregate.aggr_expr.len() == 1
            && let Expr::AggregateFunction(function) = &aggregate.aggr_expr[0]
            && function.func.name().eq_ignore_ascii_case("count")
            && let Some(argument) = function.params.args.first().and_then(column_of)
            && let LogicalPlan::Projection(inner_projection) = peel(&aggregate.input)
            && let LogicalPlan::Aggregate(dedup) = peel(&inner_projection.input)
            && dedup.aggr_expr.is_empty()
            && let Some(distinct) = dedup
                .group_expr
                .iter()
                .find(|expr| expr.schema_name().to_string() == argument.name)
        {
            let mut distinct_function = function.clone();
            distinct_function.params.args = vec![strip_alias(distinct).clone()];
            distinct_function.params.distinct = true;
            detected = Some((
                dedup.input.as_ref(),
                Expr::AggregateFunction(distinct_function),
            ));
        }
        // A nested `SELECT DISTINCT` (a scoping CTE below a plain per-key
        // aggregate) is not the count(DISTINCT) rewrite; only the top-level
        // aggregate's own DISTINCT makes the shape unsupported here.
        let top_level_distinct = aggregate.aggr_expr.iter().any(is_distinct_aggregate)
            || matches!(
                peel(&aggregate.input),
                LogicalPlan::Projection(projection)
                    if matches!(peel(&projection.input), LogicalPlan::Aggregate(inner) if inner.aggr_expr.is_empty())
            );
        match detected {
            Some((plan, expression)) => {
                right_plan = plan;
                distinct_expression = Some(expression);
            }
            None if top_level_distinct => {
                return Err(unsupported(
                    "a correlated scalar subquery with a DISTINCT aggregate",
                ));
            }
            None => {}
        }
    }
    validate_decimal_accumulators(aggregate)?;
    // The correlated keys are the aggregate's group columns; the DISTINCT
    // rewrite adds a literal-true guard group the maintained subquery drops.
    let mut right_keys = Vec::new();
    for expr in &aggregate.group_expr {
        let column = column_of(expr).ok_or_else(|| {
            unsupported("a correlated scalar subquery needs plain key columns")
        })?;
        if distinct_expression.is_some()
            && is_literal_guard_group(&aggregate.input, &column.name)
        {
            continue;
        }
        right_keys.push(column.name.clone());
    }
    if right_keys.is_empty() {
        return Err(unsupported("an uncorrelated scalar subquery"));
    }
    // The subquery returns one column: the projection field that is not a
    // key.  DataFusion's decorrelation adds helper columns (`__always_true`)
    // the maintained subquery does not materialize.
    let mut aggregate_columns = Vec::new();
    for field in subquery_projection.schema.fields() {
        if field.name().starts_with("__") {
            continue;
        }
        if !right_keys.contains(field.name()) {
            aggregate_columns.push(field.name().clone());
        }
    }
    if aggregate_columns.len() != 1 {
        return Err(unsupported("a scalar subquery must return one column"));
    }
    // A value computed from several aggregates is materialized as one
    // expression per key (only COUNT-only values need an empty-set default a
    // per-key join cannot express).
    let value_expression = scalar_value_expression(subquery_projection, &right_keys)
        .ok_or_else(|| {
            unsupported("a scalar subquery must return one aggregate value")
        })?;
    let value_expression = strip_alias(value_expression);
    let several = aggregate.aggr_expr.len() > 1;
    if several && counts_only(value_expression, aggregate) {
        return Err(unsupported(
            "a scalar subquery over several COUNT aggregates is not \
             maintained (a key without rows counts zero)",
        ));
    }
    // The join pairs the correlated keys.
    let mut join_keys = Vec::new();
    let mut on_right_keys = Vec::new();
    let mut right_qualifier = None;
    for (left_expr, right_expr) in &join.on {
        let left_column = column_of(left_expr)
            .ok_or_else(|| unsupported("a scalar-subquery key must be a column"))?;
        let right_column = column_of(right_expr)
            .ok_or_else(|| unsupported("a scalar-subquery key must be a column"))?;
        join_keys.push(left_column.name.clone());
        on_right_keys.push(right_column.name.clone());
        if right_column.relation.is_some() {
            right_qualifier = right_column.relation.clone();
        }
    }
    if join_keys.is_empty() {
        return Err(unsupported("a scalar subquery needs a correlated key"));
    }
    let mut sorted_group = right_keys.clone();
    sorted_group.sort();
    sorted_group.dedup();
    let mut sorted_on = on_right_keys;
    sorted_on.sort();
    sorted_on.dedup();
    if sorted_group != sorted_on {
        return Err(unsupported(
            "a scalar subquery correlated on keys other than its grouping",
        ));
    }
    // A value computed from several aggregates is one materialized column;
    // its whole expression maps to the runtime's raw aggregate value.
    let (value_call, value_reference) =
        scalar_value_forms(value_expression, aggregate, right_qualifier.as_ref())?;
    let value_form = if several { Some(value_reference) } else { None };
    // The decorrelated outer expression reads the subquery value by its
    // output column; the DISTINCT rewrite maps that column to the counting
    // aggregate with the subquery's computation kept.
    let distinct_value = if distinct_expression.is_some() {
        let aggregate_name = aggregate.aggr_expr[0].schema_name().to_string();
        let mut reads_aggregate = false;
        let value = value_expression
            .clone()
            .transform_down(|node| {
                let reads = node == aggregate.aggr_expr[0]
                    || matches!(&node, Expr::Column(column)
                        if column.name == aggregate_name);
                if reads {
                    reads_aggregate = true;
                    return Ok(Transformed::yes(Expr::Column(Column::from_name(
                        IVM_RIGHT_AGG_COLUMN,
                    ))));
                }
                Ok(Transformed::no(node))
            })
            .map_err(|error| unsupported(format!("a scalar subquery value {error}")))?
            .data;
        if !reads_aggregate {
            return Err(unsupported(
                "a correlated COUNT(DISTINCT ...) must read its aggregate",
            ));
        }
        let reference = Expr::Column(Column::new(
            right_qualifier.clone(),
            aggregate_columns[0].clone(),
        ));
        Some((reference, value))
    } else {
        None
    };
    let left_input = join_input(&join.left, tables)?;
    let right_input = join_input(right_plan, tables)?;
    let left = left_input.table;
    let right = right_input.table;
    // The outer projection: plain left columns plus the scalar value, or
    // computed expressions over the scalar value (`(SELECT AGG(w) ...) + 1`).
    let mut output_columns = Vec::new();
    let mut aggregate_column: Option<String> = None;
    let mut output_exprs = Vec::new();
    let mut count_zero = false;
    // The decorrelation names the scalar output per shape, so a reference is
    // the subquery value when it carries the right qualifier or exactly the
    // subquery's output name.
    let aggregate_name = aggregate_columns[0].clone();
    let on_right = |column: &Column| {
        column.relation.is_some()
            && (column.relation.as_ref() == right_qualifier.as_ref()
                || column.name == aggregate_name)
    };
    for (index, expr) in projection.expr.iter().enumerate() {
        let mut inner = expr;
        let mut alias = None;
        while let Expr::Alias(nested) = inner {
            if alias.is_none() {
                alias = Some(nested.name.clone());
            }
            inner = &nested.expr;
        }
        // DataFusion plans a scalar COUNT as
        // `CASE WHEN <subquery>.__always_true IS NULL THEN 0 ELSE
        // <subquery>.count(...) END`: the maintained value is the aggregate
        // and a key without right rows counts zero (the `count_zero` flag).
        let mut inner = inner.clone();
        if let Some(value) = scalar_count_value(&inner) {
            count_zero = true;
            inner = Expr::Column(value.clone());
        } else {
            inner = inner
                .transform_down(|node| {
                    if let Some(value) = scalar_count_value(&node) {
                        count_zero = true;
                        return Ok(Transformed::yes(Expr::Column(value.clone())));
                    }
                    Ok(Transformed::no(node))
                })
                .map_err(|error| {
                    unsupported(format!("a scalar subquery output {error}"))
                })?
                .data;
        }
        if let Some(value_form) = &value_form {
            inner = inner
                .clone()
                .transform_down(|node| {
                    if node == *value_form {
                        return Ok(Transformed::yes(Expr::Column(Column::from_name(
                            IVM_RIGHT_AGG_COLUMN,
                        ))));
                    }
                    Ok(Transformed::no(node))
                })
                .map_err(|error| {
                    unsupported(format!("a scalar subquery output {error}"))
                })?
                .data;
        }
        if let Some((reference, value)) = &distinct_value {
            inner = inner
                .clone()
                .transform_down(|node| {
                    if node == *reference {
                        return Ok(Transformed::yes(value.clone()));
                    }
                    Ok(Transformed::no(node))
                })
                .map_err(|error| {
                    unsupported(format!("a scalar subquery output {error}"))
                })?
                .data;
        }
        if let Expr::Column(column) = &inner {
            let on_value =
                column.relation.is_none() && column.name == IVM_RIGHT_AGG_COLUMN;
            if on_value || on_right(column) {
                if aggregate_column.is_some() {
                    return Err(unsupported("the scalar subquery value appears twice"));
                }
                aggregate_column = Some(alias.unwrap_or_else(|| {
                    if on_value {
                        aggregate_columns[0].clone()
                    } else {
                        column.name.clone()
                    }
                }));
            } else {
                output_columns.push(alias.unwrap_or_else(|| column.name.clone()));
            }
            continue;
        }
        // A computed output: it must compute over the scalar subquery value
        // and nothing else, and it is rendered against the runtime's raw
        // aggregate column.
        let Expr::Alias(output_alias) = expr else {
            return Err(unsupported(
                "a computed scalar subquery output needs an alias",
            ));
        };
        if !output_alias
            .name
            .chars()
            .all(|character| character.is_alphanumeric() || character == '_')
        {
            return Err(unsupported(
                "a computed scalar subquery output needs an alias",
            ));
        }
        // The outer expression reads the subquery value either as the
        // decorrelated projection column (one per subquery) or as the raw
        // aggregate value the earlier rewrite introduced.
        let is_value = |column: &Column| {
            on_right(column)
                || (column.relation.is_none() && column.name == IVM_RIGHT_AGG_COLUMN)
        };
        let mut references = 0usize;
        inner
            .apply(|node| {
                if let Expr::Column(column) = node
                    && is_value(column)
                {
                    references += 1;
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .map_err(|error| unsupported(format!("a scalar subquery output {error}")))?;
        if references == 0 {
            // The output does not depend on the aggregate value: this is a
            // plain left join with a computed projection, not a scalar
            // subquery.  Materialize the aggregate side and join normally.
            return Err(derived_source_error("a join side", &join.right));
        }
        let rewritten = inner
            .clone()
            .transform_down(|node| {
                if let Expr::Column(column) = &node
                    && is_value(column)
                {
                    return Ok(Transformed::yes(Expr::Column(Column::from_name(
                        IVM_RIGHT_AGG_COLUMN,
                    ))));
                }
                Ok(Transformed::no(node))
            })
            .map_err(|error| unsupported(format!("a scalar subquery output {error}")))?
            .data;
        let data_type = projection.schema.field(index).data_type().clone();
        output_exprs.push(LeftAggregateOutput {
            call: render_expression(&rewritten)?,
            column: output_alias.name.clone(),
            result: encode_data_type(&data_type)?,
        });
    }
    // The raw subquery value stays materialized (it is what the runtime joins
    // and sorts on); a computed-only select list names it internally.
    let aggregate_column =
        aggregate_column.unwrap_or_else(|| IVM_AGG_VALUE_COLUMN.to_string());
    for key in &left.primary_keys {
        if !output_columns.contains(key) {
            return Err(unsupported(format!(
                "a select-list scalar subquery must keep the left key {key}"
            )));
        }
    }
    let call = if let Some(distinct_expression) = &distinct_expression {
        render_expression(distinct_expression)?
    } else if several {
        value_call
    } else {
        render_expression(&aggregate.aggr_expr[0])?
    };
    // A COUNT counts zero for a key without rows; every other aggregate is
    // NULL there.  A value computed from several aggregates is NULL when any
    // NULL-producing aggregate participates, which the rejection above
    // guarantees.
    let count_zero = !several
        && (count_zero
            || matches!(
                &aggregate.aggr_expr[0],
                Expr::AggregateFunction(function)
                    if function.func.name().eq_ignore_ascii_case("count")
            ));
    Ok(ViewSpec::LeftAggregate {
        view_id: request.view_id.clone(),
        left_table_id: left.table_id.clone(),
        right_table_id: right.table_id.clone(),
        mv_table_id: request.mv_table_id.clone(),
        join_keys,
        right_keys,
        right_aggregate: call,
        aggregate_column,
        count_zero,
        output_columns,
        left_filter: left_input.filter.clone(),
        right_filter: right_input.filter.clone(),
        output_exprs,
    })
}

/// Render the comparison of a correlated scalar subquery: the aggregate
/// output columns become [`IVM_RIGHT_AGG_COLUMN`] and the left columns lose
/// their relation names.
fn render_match_predicate(
    filter: &Expr,
    aggregate_columns: &[String],
    right_qualifier: Option<&TableReference>,
    value: Option<&Expr>,
) -> Result<String> {
    let mut right_column = None;
    filter
        .apply(|node| {
            if let Expr::Column(column) = node
                && column.relation.as_ref() == right_qualifier
                && !aggregate_columns.contains(&column.name)
                && right_column.is_none()
            {
                right_column = Some(column.name.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(|error| unsupported(format!("a scalar subquery condition {error}")))?;
    if let Some(column) = right_column {
        return Err(unsupported(format!(
            "a correlated condition over the right column {column}"
        )));
    }
    let mut transformed = filter.clone();
    if let Some(value) = value {
        // A value computed from several aggregates is one materialized
        // column, so its whole expression maps to that column.
        transformed = transformed
            .transform_down(|node| {
                if node == *value {
                    Ok(Transformed::yes(Expr::Column(Column::from_name(
                        IVM_RIGHT_AGG_COLUMN,
                    ))))
                } else {
                    Ok(Transformed::no(node))
                }
            })
            .map_err(|error| unsupported(format!("a scalar subquery condition {error}")))?
            .data;
    }
    let transformed = transformed
        .transform_down(|node| match node {
            Expr::Column(column) if aggregate_columns.contains(&column.name) => Ok(
                Transformed::yes(Expr::Column(Column::from_name(IVM_RIGHT_AGG_COLUMN))),
            ),
            Expr::Column(column) if column.relation.is_some() => Ok(Transformed::yes(
                Expr::Column(Column::from_name(column.name.clone())),
            )),
            other => Ok(Transformed::no(other)),
        })
        .map_err(|error| unsupported(format!("a scalar subquery condition {error}")))?;
    let ast = Unparser::default()
        .expr_to_sql(&transformed.data)
        .map_err(|error| unsupported(format!("a scalar subquery condition {error}")))?;
    Ok(ast.to_string())
}

pub(super) fn semi_anti_output_columns(
    join: &Join,
    projection: Option<&Projection>,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left: &IvmTable,
    right: &IvmTable,
) -> Result<Vec<String>> {
    match projection {
        Some(projection) => {
            if !is_plain_projection(projection) {
                return Err(unsupported("computed columns in a semi/anti join output"));
            }
            let mut columns = Vec::new();
            // A matched right key equals its left join key, so a projection
            // that carries the right key name (an inner join collapsed to a
            // semi join) materializes the left key column instead.
            let right_key_to_left = join
                .on
                .iter()
                .filter_map(|(left_expr, right_expr)| {
                    Some((
                        column_of(right_expr)?.name.clone(),
                        column_of(left_expr)?.name.clone(),
                    ))
                })
                .collect::<Vec<_>>();
            // A correlated key keeps its left name in the output even when
            // both sides carry it (the aggregate's group column has the
            // same name); on matched semi rows the values are equal.
            let left_key_names = join
                .on
                .iter()
                .filter_map(|(left_expr, _)| column_of(left_expr))
                .map(|column| column.name.clone())
                .collect::<Vec<_>>();
            for expr in &projection.expr {
                let column = column_of(expr).ok_or_else(|| {
                    unsupported("semi/anti output must be plain columns")
                })?;
                let side = side_of(column, left_alias, right_alias, left, right);
                let renamed_key = (side == Some(Side::Right))
                    .then(|| {
                        right_key_to_left
                            .iter()
                            .find(|(right_key, left_key)| {
                                right_key == &column.name
                                    && left.schema.field_with_name(left_key).is_ok()
                            })
                            .map(|(_, left_key)| left_key.clone())
                    })
                    .flatten();
                let on_left = side == Some(Side::Left)
                    || (left.schema.field_with_name(&column.name).is_ok()
                        && right.schema.field_with_name(&column.name).is_err())
                    || (left_key_names.contains(&column.name)
                        && left.schema.field_with_name(&column.name).is_ok());
                if !on_left && renamed_key.is_none() {
                    return Err(unsupported(format!(
                        "semi/anti join output column {} is not a left column",
                        column.name
                    )));
                }
                let name = renamed_key.unwrap_or_else(|| column.name.clone());
                if !columns.contains(&name) {
                    columns.push(name);
                }
            }
            Ok(columns)
        }
        None => Ok(join
            .left
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect()),
    }
}

fn analyze_cross_join(
    join: &Join,
    projection: Option<&Projection>,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    let left = join_input(&join.left, tables)?;
    let right = join_input(&join.right, tables)?;
    let left_filter = left.filter.clone();
    let right_filter = right.filter.clone();
    let (left, left_alias) = (left.table, left.alias.as_deref());
    let (right, right_alias) = (right.table, right.alias.as_deref());
    if left.primary_keys.is_empty() || right.primary_keys.is_empty() {
        return Err(unsupported(
            "a cross join needs primary keys on both sources",
        ));
    }
    let payloads = match projection {
        Some(projection) => join_payloads(
            Some(projection),
            left_alias,
            right_alias,
            left,
            right,
            &[],
            &[],
            false,
            &[],
        )?,
        None => {
            // The optimizer drops the projection when the pruned join output
            // is exactly the select list: every column of the output belongs
            // to one side.  The join schema keeps each side's qualifier, which
            // disambiguates columns the two sides share a name with.
            let mut payloads = JoinPayloads::default();
            for (qualifier, field) in join.schema.iter() {
                let column = match qualifier {
                    Some(qualifier) => datafusion::common::Column::new(
                        Some(qualifier.clone()),
                        field.name(),
                    ),
                    None => datafusion::common::Column::new_unqualified(field.name()),
                };
                let side =
                    side_of(&column, left_alias, right_alias, left, right).ok_or_else(|| {
                        unsupported(format!(
                            "cross join output column {} is ambiguous; use distinct names \
                             or aliases",
                            field.name()
                        ))
                    })?;
                payloads.push(side, field.name().clone(), field.name().clone());
            }
            payloads
        }
    };
    let mut conditions = Vec::new();
    if let Some(filter) = &join.filter {
        for conjunct in split_conjunction(filter) {
            let (left_column, right_column, op) =
                column_compare(conjunct, left_alias, right_alias, left, right)?;
            conditions.push(SemiAntiCondition {
                left_column,
                right_column,
                op,
                is_not_true: false,
            });
        }
    }
    // Like the inner join, a cross join materializes the columns its pair
    // condition compares when the select list does not carry them.
    let compact = payloads.left_count == 1
        && payloads.right_count == 1
        && conditions.iter().all(|condition| {
            pair_compatible(
                condition,
                payloads.left_value.as_deref().expect("one left payload"),
                payloads.right_value.as_deref().expect("one right payload"),
            )
        });
    let (left_value, right_value, output_columns, pair_filter) = if compact {
        let left_value = payloads.left_value.clone().expect("one left payload");
        let right_value = payloads.right_value.clone().expect("one right payload");
        let pair_filter =
            render_pair_conditions(&conditions, &left_value, &right_value, "cross join")?;
        (left_value, right_value, Vec::new(), pair_filter)
    } else {
        if payloads.left_count == 0 || payloads.right_count == 0 {
            return Err(unsupported(
                "a cross join needs at least one column from each side",
            ));
        }
        let left_value = payloads.left_value.clone().expect("one left payload");
        let right_value = payloads.right_value.clone().expect("one right payload");
        let mut output_columns = payloads.output_columns;
        materialize_condition_columns(&mut output_columns, &conditions);
        uniquify_wide_output_names(&mut output_columns, &[]);
        check_wide_output_names(&output_columns, &[])?;
        let pair_filter =
            render_wide_pair_conditions(&conditions, &output_columns, "cross join")?;
        (left_value, right_value, output_columns, pair_filter)
    };
    Ok(ViewSpec::CrossJoin {
        view_id: request.view_id.clone(),
        left_table_id: left.table_id.clone(),
        right_table_id: right.table_id.clone(),
        output_table_id: request.mv_table_id.clone(),
        left_value,
        right_value,
        output_columns,
        payload_names: Vec::new(),
        left_filter,
        right_filter,
        pair_filter,
    })
}

/// An outer join that keeps every row of `left`: a lookup join when the right
/// side is keyed by the join keys (at most one match per left row), otherwise
/// a pair-keyed left join over two keyed sources.
/// An external-source shape rejection: a hard error (no `UnsupportedShape`
/// attachment), because a Tier-2 fallback could not maintain it either — a
/// refresh has no LakeSoul table to open for an external source.
pub(super) fn external_shape_error(what: impl std::fmt::Display) -> rootcause::Report {
    rootcause::report!("{what}")
}

/// Analyze `fact LEFT JOIN external_dim` into an [`ViewSpec::ExternalJoin`].
///
/// The external side is read at refresh time; it needs no key, no declared
/// primary key and no changelog.  A declared unique key equal to the join
/// keys keys the output by the fact row alone; otherwise the output
/// materializes a per-match identity column.
#[allow(clippy::too_many_arguments)]
fn analyze_external_join(
    _join: &Join,
    projection: Option<&Projection>,
    left: &IvmTable,
    right: &IvmTable,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    join_keys: Vec<String>,
    right_keys: Vec<String>,
    key_exprs: &JoinKeyExprs,
    left_filter: Option<String>,
    right_filter: Option<String>,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    let external = request
        .external_sources
        .get(&right.table_id)
        .cloned()
        .ok_or_else(|| {
            external_shape_error(format!(
                "external table {} is not an external source of this statement",
                right.table_name
            ))
        })?;
    if !key_exprs.right.iter().all(|expr| expr.is_empty()) {
        return Err(external_shape_error(
            "an external join's right keys must be plain columns of the external table",
        ));
    }
    let payloads = match projection {
        Some(projection) => join_payloads(
            Some(projection),
            left_alias,
            right_alias,
            left,
            right,
            &join_keys,
            &right_keys,
            false,
            &[],
        )?,
        None => join_payloads_from_fields(
            &_join.schema,
            left_alias,
            right_alias,
            left,
            right,
            &join_keys,
            &right_keys,
            false,
            None,
            &[],
        )?,
    };
    let mut payloads = payloads;
    // The left primary keys are materialized by the layout itself; selecting
    // one does not widen the payloads.
    payloads.drop_carried_left(&left.primary_keys);
    // The external layout carries the left primary keys under their source
    // names, so a right payload may not reuse any of them.
    let mut reserved = join_keys.clone();
    reserved.extend(left.primary_keys.iter().cloned());
    uniquify_wide_output_names(&mut payloads.output_columns, &reserved);
    check_wide_output_names(&payloads.output_columns, &reserved)?;
    if let Some(column) = payloads
        .output_columns
        .iter()
        .find(|column| column.name.starts_with("__ivm_"))
    {
        return Err(external_shape_error(format!(
            "external join payload {} was renamed to {} because it collides with a \
             carried key; add a distinct SQL alias",
            column.column, column.name
        )));
    }
    let right_keys = if join_keys == right_keys {
        Vec::new()
    } else {
        right_keys
    };
    let effective = if right_keys.is_empty() {
        &join_keys
    } else {
        &right_keys
    };
    let unique = external.unique_for(effective);
    Ok(ViewSpec::ExternalJoin {
        view_id: request.view_id.clone(),
        left_table_id: left.table_id.clone(),
        external,
        output_table_id: request.mv_table_id.clone(),
        join_keys,
        right_keys,
        key_exprs: key_exprs.clone(),
        output_columns: payloads.output_columns,
        left_filter,
        right_filter,
        unique,
    })
}

#[allow(clippy::too_many_arguments)]
/// Whether the join keys are exactly the table's primary key, so one row
/// matches at most one joined row.
fn keys_are_primary(table: &IvmTable, keys: &[String], exprs: &[String]) -> bool {
    let mut expected = table.primary_keys.clone();
    expected.sort();
    // A computed key is materialized under a hidden name; the joined side is
    // still keyed by the plain column its expression renders, so the key
    // names read through the expressions.
    let mut keys = keys
        .iter()
        .enumerate()
        .map(|(index, key)| {
            match exprs
                .get(index)
                .filter(|expr| !expr.is_empty())
                .filter(|expr| table.schema.field_with_name(expr).is_ok())
            {
                Some(expr) => expr.clone(),
                None => key.clone(),
            }
        })
        .collect::<Vec<_>>();
    keys.sort();
    !expected.is_empty() && expected == keys
}

/// Whether a projection reads only one side of a join.
fn projection_reads_only_side(
    projection: &Projection,
    side: Side,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left: &IvmTable,
    right: &IvmTable,
) -> bool {
    projection.expr.iter().all(|expr| {
        let mut only = true;
        let _ = expr.apply(|node| {
            if let Expr::Column(column) = node
                && side_of(column, left_alias, right_alias, left, right) != Some(side)
            {
                only = false;
            }
            Ok(TreeNodeRecursion::Continue)
        });
        only
    })
}

/// A single-sided outer join whose other side is keyed by the join keys: a
/// `LEFT` keeps every left row exactly once (the right side matches at most
/// one row), so selecting only the left columns is the left table itself.
fn single_sided_outer_join_row(
    projection: &Projection,
    side: &LogicalPlan,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    let plan = Projection::try_new(projection.expr.clone(), Arc::new(side.clone()))
        .map_err(|error| {
            unsupported(format!("a single-sided join projection {error}"))
        })?;
    analyze_row(&LogicalPlan::Projection(plan), tables, request)
}

#[allow(clippy::too_many_arguments)]
fn analyze_outer_join(
    kind: &str,
    join_schema: &datafusion::common::DFSchema,
    projection: Option<&Projection>,
    left: &IvmTable,
    right: &IvmTable,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    join_keys: Vec<String>,
    right_keys: Vec<String>,
    key_exprs: &JoinKeyExprs,
    left_filter: Option<String>,
    right_filter: Option<String>,
    null_safe: bool,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    // Same-named keys stay compact (the right keys default to the left ones).
    let right_keys = if join_keys == right_keys {
        Vec::new()
    } else {
        right_keys
    };
    let effective_right_keys = if right_keys.is_empty() {
        join_keys.clone()
    } else {
        right_keys.clone()
    };
    // The preserved left join key is the output key column; a padded right
    // key is materialized under a distinct name when selected.
    let key_names = join_keys.clone();
    let payloads = match projection {
        Some(projection) => join_payloads(
            Some(projection),
            left_alias,
            right_alias,
            left,
            right,
            &join_keys,
            &effective_right_keys,
            true,
            &key_names,
        )?,
        None => join_payloads_from_fields(
            join_schema,
            left_alias,
            right_alias,
            left,
            right,
            &join_keys,
            &effective_right_keys,
            true,
            request.referenced_columns.as_ref(),
            &key_names,
        )?,
    };
    let lookup = keys_are_primary(right, &effective_right_keys, &key_exprs.right);
    let mut payloads = payloads;
    if lookup {
        // The lookup layout materializes the left primary keys itself, so
        // selecting one does not widen the payloads.
        payloads.drop_carried_left(&left.primary_keys);
    }
    // A pruned left join may keep only left columns: with no right payload
    // and a right side keyed by the join keys, the result is exactly the left
    // rows (the null extension is not projected).
    if lookup && payloads.right_count == 0 && projection.is_none() {
        let mut columns = Vec::new();
        for (qualifier, field) in join_schema.iter() {
            let column = datafusion::common::Column::new(
                qualifier.map(|qualifier| qualifier.table().to_string()),
                field.name(),
            );
            match side_of(&column, left_alias, right_alias, left, right) {
                Some(Side::Left) => columns.push(field.name().clone()),
                Some(Side::Right) => {
                    if !effective_right_keys.contains(field.name()) {
                        return Err(unsupported(
                            "a left join without a right payload keeps a right column",
                        ));
                    }
                }
                None => {
                    return Err(unsupported("a left join output column is ambiguous"));
                }
            }
        }
        if !columns.is_empty() {
            for key in &left.primary_keys {
                if !columns.contains(key) {
                    columns.push(key.clone());
                }
            }
            return Ok(ViewSpec::Row {
                view_id: request.view_id.clone(),
                source_table_id: left.table_id.clone(),
                mv_table_id: request.mv_table_id.clone(),
                output_columns: columns,
                output_exprs: Vec::new(),
                filter: left_filter,
                scalar: None,
            });
        }
    }
    // A single-sided payload is safe for a pair-keyed outer join: the wide
    // output still carries both hidden row identities (and the join key), so
    // unmatched or duplicate pairs remain distinguishable.  Only a layout
    // with no payload at all is impossible.
    if !lookup
        && (payloads.left_count == 0 || payloads.right_count == 0)
        && payloads.output_columns.is_empty()
    {
        return Err(unsupported(format!(
            "a {kind} needs at least one column from each side"
        )));
    }
    // The lookup layout carries the left primary keys under their source
    // names, so a right payload may not reuse any of them.
    let mut reserved = key_names.clone();
    if lookup {
        reserved.extend(left.primary_keys.iter().cloned());
    }
    let (left_value, right_value, output_columns, payload_names) =
        compact_or_wide(payloads, &reserved, kind)?;
    if lookup {
        // The right side is keyed by the join keys, so its keys are a
        // non-nullable primary key: a NULL left key never matches and the
        // lookup needs no null-safe flag.
        Ok(ViewSpec::LookupJoin {
            view_id: request.view_id.clone(),
            left_table_id: left.table_id.clone(),
            right_table_id: right.table_id.clone(),
            output_table_id: request.mv_table_id.clone(),
            join_keys,
            right_keys,
            key_exprs: key_exprs.clone(),
            left_filter,
            right_filter,
            left_value,
            right_value,
            output_columns,
            payload_names,
            state_table_id: None,
        })
    } else if !left.primary_keys.is_empty() && !right.primary_keys.is_empty() {
        Ok(ViewSpec::LeftJoin {
            view_id: request.view_id.clone(),
            left_table_id: left.table_id.clone(),
            right_table_id: right.table_id.clone(),
            output_table_id: request.mv_table_id.clone(),
            join_keys,
            right_keys,
            key_exprs: key_exprs.clone(),
            left_value,
            right_value,
            output_columns,
            payload_names,
            identity_column: false,
            left_filter,
            right_filter,
            null_safe,
        })
    } else {
        Err(unsupported(format!(
            "{kind} JOIN needs keyed sources (or a right source keyed by the join keys)"
        )))
    }
}

/// One join input: the source table, its alias and an optional side filter.
pub(super) struct JoinInput<'a> {
    pub(super) table: &'a IvmTable,
    pub(super) alias: Option<String>,
    pub(super) filter: Option<String>,
}

pub(super) fn join_input<'a>(
    plan: &'a LogicalPlan,
    tables: &'a HashMap<String, IvmTable>,
) -> Result<JoinInput<'a>> {
    // A side filter is pushed below the join as a `Filter`; column pruning
    // may add a plain projection above it. Scan-level filters land in the
    // scan's pushed filters. The alias may sit anywhere in the chain.
    //
    // The derived marker carries the outermost projection (when there is
    // one): the step's analysis reads it for the output columns and the
    // projection stays part of the step, so the parent's references keep
    // resolving.
    let mut projection_plan: Option<&LogicalPlan> = None;
    let mut alias = None;
    let mut filter = None;
    let mut node = plan;
    loop {
        match node {
            LogicalPlan::SubqueryAlias(inner) => {
                if alias.is_none() {
                    alias = Some(inner.alias.table().to_string());
                }
                node = &inner.input;
            }
            LogicalPlan::Filter(predicate) => {
                // A HAVING-style filter over an aggregate carries its scalar
                // subquery in the predicate; that is the aggregate step's
                // own analysis (the having-lookup path), not a side filter
                // this join can render.  Cut the whole side as a step.
                if crate::sql::aggregates::has_scalar_subquery(&predicate.predicate) {
                    return Err(derived_source_error("a join side", plan));
                }
                filter =
                    Some(combine_filter(filter, render_filter(&predicate.predicate)?));
                node = &predicate.input;
            }
            LogicalPlan::Projection(projection) => {
                // A plain column projection may alias its columns
                // (`SELECT b.k AS k FROM b`), which is what a subquery over a
                // join side normally looks like.
                if !projection
                    .expr
                    .iter()
                    .all(|expr| matches!(strip_alias(expr), Expr::Column(_)))
                {
                    // A computed projection over a compound source is a
                    // normal derived step: materialize it, then the join
                    // side becomes a table.  This covers a business key
                    // computed over an aggregate and a computed join side.
                    if derived_sourceable(&projection.input) {
                        return Err(derived_source_error("a join side", node));
                    }
                    return Err(unsupported(
                        "join input must be a table or a plain column projection",
                    ));
                }
                if projection_plan.is_none() {
                    projection_plan = Some(node);
                }
                node = &projection.input;
            }
            LogicalPlan::TableScan(scan) => {
                if let Some(pushed) = scan_filter(&scan.filters)? {
                    filter = Some(combine_filter(filter, pushed));
                }
                let source = resolve_table(tables, &scan.table_name)?;
                return Ok(JoinInput {
                    table: source,
                    alias,
                    filter,
                });
            }
            LogicalPlan::Aggregate(_) => {
                // A grouped join side is materialized as a derived
                // aggregate view; a plain column projection above it stays
                // part of the step so its select aliases keep resolving.
                let plan = projection_plan.unwrap_or(node);
                return Err(derived_source_error("a join side", plan));
            }
            _ if derived_sourceable(node) => {
                let plan = projection_plan.unwrap_or(node);
                return Err(derived_source_error("a join side", plan));
            }
            _ => return Err(unsupported("join input must be a table")),
        }
    }
}

/// Render non-equality join conditions over the pair payload aliases
/// (`left_value` / `right_value`).
///
/// Each condition must compare the two payload columns, so the runtime can
/// evaluate it on the joined pair; conditions over other columns cannot be
/// evaluated because those columns are not materialized.
fn render_pair_conditions(
    conditions: &[SemiAntiCondition],
    left_value: &str,
    right_value: &str,
    shape: &str,
) -> Result<Option<String>> {
    if conditions.is_empty() {
        return Ok(None);
    }
    let mut parts = Vec::with_capacity(conditions.len());
    for condition in conditions {
        let op = if condition.left_column == left_value
            && condition.right_column == right_value
        {
            condition.op
        } else if condition.left_column == right_value
            && condition.right_column == left_value
        {
            flip(condition.op)
        } else {
            return Err(unsupported(format!(
                "a {shape} condition must compare the left and right payload columns"
            )));
        };
        parts.push(format!("left_value {} right_value", compare_op_sql(op),));
    }
    Ok(Some(parts.join(" AND ")))
}

/// Rebind a compact pair filter's `left_value` / `right_value` identifiers
/// to the wide frame aliases after a derived step widens its payloads.
pub(crate) fn bind_compact_pair_filter(
    filter: &str,
    left: &JoinOutputColumn,
    right: &JoinOutputColumn,
) -> String {
    let left_alias = wide_pair_alias(left);
    let right_alias = wide_pair_alias(right);
    let mut out =
        String::with_capacity(filter.len() + left_alias.len() + right_alias.len());
    let mut index = 0;
    while index < filter.len() {
        let ch = filter[index..].chars().next().expect("index in bounds");
        if ch.is_ascii_alphabetic() || ch == '_' {
            let start = index;
            index += ch.len_utf8();
            while index < filter.len() {
                let next = filter[index..].chars().next().expect("index in bounds");
                if next.is_ascii_alphanumeric() || next == '_' {
                    index += next.len_utf8();
                } else {
                    break;
                }
            }
            match &filter[start..index] {
                "left_value" => out.push_str(&left_alias),
                "right_value" => out.push_str(&right_alias),
                ident => out.push_str(ident),
            }
            continue;
        }
        out.push(ch);
        index += ch.len_utf8();
    }
    out
}

/// Render non-equality pair conditions over a wide join's output columns,
/// which the layout carries as `__left_*` / `__right_*` fields.
fn render_wide_pair_conditions(
    conditions: &[SemiAntiCondition],
    output_columns: &[JoinOutputColumn],
    shape: &str,
) -> Result<Option<String>> {
    if conditions.is_empty() {
        return Ok(None);
    }
    let mut parts = Vec::with_capacity(conditions.len());
    for condition in conditions {
        let find = |side: JoinSide, column: &str| {
            output_columns
                .iter()
                .find(|output| output.side == side && output.column == column)
        };
        let left = find(JoinSide::Left, &condition.left_column).ok_or_else(|| {
            unsupported(format!(
                "a {shape} condition must compare materialized left and right columns"
            ))
        })?;
        let right = find(JoinSide::Right, &condition.right_column).ok_or_else(|| {
            unsupported(format!(
                "a {shape} condition must compare materialized left and right columns"
            ))
        })?;
        parts.push(format!(
            "{} {} {}",
            wide_pair_alias(left),
            compare_op_sql(condition.op),
            wide_pair_alias(right)
        ));
    }
    Ok(Some(parts.join(" AND ")))
}

/// Whether a non-equality condition compares exactly the compact pair
/// payloads (in either order).
fn pair_compatible(
    condition: &SemiAntiCondition,
    left_value: &str,
    right_value: &str,
) -> bool {
    (condition.left_column == left_value && condition.right_column == right_value)
        || (condition.left_column == right_value && condition.right_column == left_value)
}

/// Materialize the columns a non-equality condition compares but the select
/// list does not carry as hidden wide payloads, so the pair filter can
/// evaluate them; [`join_condition_column_name`] names them and the MV schema
/// helper spells the same columns.
fn materialize_condition_columns(
    output_columns: &mut Vec<JoinOutputColumn>,
    conditions: &[SemiAntiCondition],
) {
    for condition in conditions {
        for (side, column) in [
            (JoinSide::Left, &condition.left_column),
            (JoinSide::Right, &condition.right_column),
        ] {
            if !output_columns
                .iter()
                .any(|output| output.side == side && &output.column == column)
            {
                output_columns.push(JoinOutputColumn {
                    side,
                    column: column.clone(),
                    name: join_condition_column_name(side, column),
                });
            }
        }
    }
}

/// Which join sides an expression references.
fn expression_sides(
    expr: &Expr,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left: &IvmTable,
    right: &IvmTable,
) -> Result<(bool, bool)> {
    let mut uses_left = false;
    let mut uses_right = false;
    let mut failure = None;
    let _ = expr.apply(|node| {
        if let Expr::Column(column) = node {
            match side_of(column, left_alias, right_alias, left, right) {
                Some(Side::Left) => uses_left = true,
                Some(Side::Right) => uses_right = true,
                None => {
                    failure = Some(unsupported(format!(
                        "join filter column {} does not belong to either side",
                        column.name
                    )));
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if let Some(error) = failure {
        return Err(error);
    }
    Ok((uses_left, uses_right))
}

/// The source columns a residual join predicate references.
fn residual_pair_columns(expr: &Expr) -> Result<Vec<Column>> {
    let mut columns: Vec<Column> = Vec::new();
    expr.apply(|node| {
        if let Expr::Column(column) = node
            && !columns.contains(column)
        {
            columns.push(column.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(|error| unsupported(format!("join filter {error}")))?;
    Ok(columns)
}

/// The pair-frame alias of a plain join key referenced by a residual filter,
/// or `None` when the column has to be read from a wide output column.
fn residual_key_alias(
    column: &Column,
    side: Side,
    join_keys: &[String],
    right_keys: &[String],
    key_exprs: &JoinKeyExprs,
) -> Option<String> {
    match side {
        Side::Left => join_keys
            .iter()
            .position(|key| key == &column.name)
            .filter(|index| {
                key_exprs
                    .left
                    .get(*index)
                    .is_none_or(|expr| expr.is_empty())
            })
            .map(|_| column.name.clone()),
        Side::Right => right_keys
            .iter()
            .position(|key| key == &column.name)
            .filter(|index| {
                key_exprs
                    .right
                    .get(*index)
                    .is_none_or(|expr| expr.is_empty())
            })
            .map(|index| format!("__right_{}", join_keys[index])),
    }
}

fn join_side(side: Side) -> JoinSide {
    match side {
        Side::Left => JoinSide::Left,
        Side::Right => JoinSide::Right,
    }
}

/// Collect the source columns a cross-side residual predicate reads and
/// materialize any the select list did not carry as hidden output columns.
/// The predicate is rendered only after the wide output names are finalized,
/// so duplicate payload names cannot leave it pointing at a stale alias.
#[allow(clippy::too_many_arguments)]
fn materialize_residual_pair_columns(
    expr: &Expr,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left: &IvmTable,
    right: &IvmTable,
    join_keys: &[String],
    right_keys: &[String],
    key_exprs: &JoinKeyExprs,
    payloads: &mut JoinPayloads,
) -> Result<()> {
    for column in residual_pair_columns(expr)? {
        let side =
            side_of(&column, left_alias, right_alias, left, right).ok_or_else(|| {
                unsupported(format!(
                    "join filter column {} does not belong to either side",
                    column.name
                ))
            })?;
        if residual_key_alias(&column, side, join_keys, right_keys, key_exprs).is_some() {
            continue;
        }
        let join_side = join_side(side);
        if payloads
            .output_columns
            .iter()
            .any(|output| output.side == join_side && output.column == column.name)
        {
            continue;
        }
        let base = join_condition_column_name(join_side, &column.name);
        let mut name = base.clone();
        let mut suffix = 1;
        while payloads
            .output_columns
            .iter()
            .any(|output| output.name == name)
        {
            name = format!("{base}_{suffix}");
            suffix += 1;
        }
        payloads.push(side, column.name, name);
    }
    Ok(())
}

/// Render a general residual join predicate over the wide pair frame's
/// `__left_*` / `__right_*` columns after the output names are finalized.
#[allow(clippy::too_many_arguments)]
fn render_residual_pair_filter(
    expr: &Expr,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left: &IvmTable,
    right: &IvmTable,
    join_keys: &[String],
    right_keys: &[String],
    key_exprs: &JoinKeyExprs,
    output_columns: &[JoinOutputColumn],
) -> Result<String> {
    let mut mappings: Vec<(Side, String, String)> = Vec::new();
    for column in residual_pair_columns(expr)? {
        let side =
            side_of(&column, left_alias, right_alias, left, right).ok_or_else(|| {
                unsupported(format!(
                    "join filter column {} does not belong to either side",
                    column.name
                ))
            })?;
        let pair_name =
            match residual_key_alias(&column, side, join_keys, right_keys, key_exprs) {
                Some(alias) => alias,
                None => {
                    let join_side = join_side(side);
                    let output = output_columns
                        .iter()
                        .find(|output| {
                            output.side == join_side && output.column == column.name
                        })
                        .ok_or_else(|| {
                            unsupported(format!(
                                "join filter column {} was not materialized",
                                column.name
                            ))
                        })?;
                    join_side_alias(output.side, &output.name)
                }
            };
        mappings.push((side, column.name, pair_name));
    }
    let renamed = expr
        .clone()
        .transform_down(|node| match &node {
            Expr::Column(column) => {
                let side = side_of(column, left_alias, right_alias, left, right)
                    .ok_or_else(|| {
                        datafusion::error::DataFusionError::Plan(format!(
                            "join filter column {} does not belong to either side",
                            column.name
                        ))
                    })?;
                let pair_name = mappings
                    .iter()
                    .find(|(existing_side, name, _)| {
                        *existing_side == side && name == &column.name
                    })
                    .map(|(_, _, pair_name)| pair_name.clone())
                    .ok_or_else(|| {
                        datafusion::error::DataFusionError::Plan(format!(
                            "join filter column {} was not mapped",
                            column.name
                        ))
                    })?;
                Ok(Transformed::yes(Expr::Column(Column::from_name(pair_name))))
            }
            _ => Ok(Transformed::no(node)),
        })
        .map_err(|error| unsupported(format!("join filter {error}")))?;
    render_expression(&renamed.data)
}

/// `col = col` equality, used for join keys.
fn equi_columns(expr: &Expr) -> Option<(&Column, &Column)> {
    let Expr::BinaryExpr(binary) = expr else {
        return None;
    };
    if binary.op != Operator::Eq {
        return None;
    }
    let left = column_of(&binary.left)?;
    let right = column_of(&binary.right)?;
    Some((left, right))
}

/// `left.col op right.col`, normalized so the first column is on the left side
/// of the join.
fn column_compare(
    expr: &Expr,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left: &IvmTable,
    right: &IvmTable,
) -> Result<(String, String, CompareOp)> {
    let Expr::BinaryExpr(binary) = expr else {
        return Err(unsupported("join conditions must compare columns"));
    };
    let first = column_of(&binary.left)
        .ok_or_else(|| unsupported("join conditions must compare columns"))?;
    let second = column_of(&binary.right)
        .ok_or_else(|| unsupported("join conditions must compare columns"))?;
    let op = compare_op(binary.op)?;
    let first_side = side_of(first, left_alias, right_alias, left, right);
    let second_side = side_of(second, left_alias, right_alias, left, right);
    let ambiguous = |column: &Column| {
        column.relation.is_none()
            && left.schema.field_with_name(&column.name).is_ok()
            && right.schema.field_with_name(&column.name).is_ok()
    };
    match (first_side, second_side) {
        (Some(Side::Left), Some(Side::Right)) => {
            Ok((first.name.clone(), second.name.clone(), op))
        }
        (Some(Side::Right), Some(Side::Left)) => {
            Ok((second.name.clone(), first.name.clone(), flip(op)))
        }
        // A derived step's column loses its old qualifier when the join is
        // rewritten; an unqualified name present on both sides is the side
        // opposite the other operand.
        (None, Some(Side::Right)) if ambiguous(first) => {
            Ok((first.name.clone(), second.name.clone(), op))
        }
        (None, Some(Side::Left)) if ambiguous(first) => {
            Ok((second.name.clone(), first.name.clone(), flip(op)))
        }
        (Some(Side::Left), None) if ambiguous(second) => {
            Ok((first.name.clone(), second.name.clone(), op))
        }
        (Some(Side::Right), None) if ambiguous(second) => {
            Ok((second.name.clone(), first.name.clone(), flip(op)))
        }
        _ => Err(unsupported(
            "join conditions must compare a left and a right column",
        )),
    }
}

fn side_of(
    column: &Column,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left: &IvmTable,
    right: &IvmTable,
) -> Option<Side> {
    if let Some(relation) = &column.relation {
        let relation = relation.table();
        if left_alias == Some(relation)
            || (left_alias.is_none() && relation == left.table_name)
        {
            return Some(Side::Left);
        }
        if right_alias == Some(relation)
            || (right_alias.is_none() && relation == right.table_name)
        {
            return Some(Side::Right);
        }
    }
    let on_left = left.schema.field_with_name(&column.name).is_ok();
    let on_right = right.schema.field_with_name(&column.name).is_ok();
    match (on_left, on_right) {
        (true, false) => Some(Side::Left),
        (false, true) => Some(Side::Right),
        (true, true) if column.relation.is_some() => {
            // Both sides carry the name (two scans of one table, as in
            // Q21's self-anti-join).  A qualified column whose relation
            // matches neither alias belongs to the side that lost its
            // alias when it was materialized as a derived step: its scan
            // carries no alias, while the other side kept its own.
            match (left_alias, right_alias) {
                (None, Some(_)) => Some(Side::Left),
                (Some(_), None) => Some(Side::Right),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The payload columns of a join select list, split by side.
#[derive(Default)]
struct JoinPayloads {
    /// The wide output columns in select order, join keys removed.
    output_columns: Vec<JoinOutputColumn>,
    /// The first left output column (the compact payload fallback).
    left_value: Option<String>,
    /// The first right output column (the compact payload fallback).
    right_value: Option<String>,
    /// The selected name of the first left payload.
    left_name: Option<String>,
    /// The selected name of the first right payload.
    right_name: Option<String>,
    /// How many payload columns the left side contributes.
    left_count: usize,
    /// How many payload columns the right side contributes.
    right_count: usize,
    /// Whether the padded side's join key was selected and materialized as its
    /// own nullable payload (an outer join needs the key distinct from the
    /// preserved side's key column).
    materialized_right_key: bool,
}

impl JoinPayloads {
    /// Drop the left payloads the layout carries by itself (a lookup or
    /// external join materializes the left primary keys), so a statement that
    /// selects them does not widen or duplicate them.  A sole carried key is
    /// kept only when there is no other payload left to keep the output
    /// non-empty.
    fn drop_carried_left(&mut self, carried: &[String]) {
        let dropped = self
            .output_columns
            .iter()
            .filter(|column| {
                column.side == JoinSide::Left && carried.contains(&column.column)
            })
            .count();
        if dropped == 0 || (dropped == self.left_count && self.right_count == 0) {
            return;
        }
        self.output_columns.retain(|column| {
            !(column.side == JoinSide::Left && carried.contains(&column.column))
        });
        self.left_count -= dropped;
        let first = self
            .output_columns
            .iter()
            .find(|column| column.side == JoinSide::Left);
        self.left_value = first.map(|column| column.column.clone());
        self.left_name = first.map(|column| column.name.clone());
    }

    /// A payload name that is distinct from every key and existing output
    /// column, so a materialized padded-side key cannot collide with the
    /// preserved key column.
    fn unique_name(&self, base: &str, reserved: &[String]) -> String {
        let taken = |name: &str| {
            reserved.iter().any(|key| key == name)
                || self.output_columns.iter().any(|column| column.name == name)
        };
        if !taken(base) {
            return base.to_string();
        }
        let mut suffix = 1;
        loop {
            let candidate = format!("{base}_{suffix}");
            if !taken(&candidate) {
                return candidate;
            }
            suffix += 1;
        }
    }

    /// Materialize a padded-side right key as a nullable payload.  The
    /// preferred select alias is used when it cannot collide with the join
    /// key columns; otherwise a hidden internal name is chosen.
    fn push_right_key(&mut self, column: String, preferred: &str, reserved: &[String]) {
        let name = if reserved.iter().any(|key| key == preferred)
            || self
                .output_columns
                .iter()
                .any(|column| column.name == preferred)
        {
            let base = format!("__ivm_right_key_{column}");
            self.unique_name(&base, reserved)
        } else {
            preferred.to_string()
        };
        self.materialized_right_key = true;
        self.push(Side::Right, column, name);
    }

    /// Record one payload column from `side`.
    fn push(&mut self, side: Side, column: String, name: String) {
        match side {
            Side::Left => {
                self.left_count += 1;
                if self.left_value.is_none() {
                    self.left_value = Some(column.clone());
                    self.left_name = Some(name.clone());
                }
            }
            Side::Right => {
                self.right_count += 1;
                if self.right_value.is_none() {
                    self.right_value = Some(column.clone());
                    self.right_name = Some(name.clone());
                }
            }
        }
        self.output_columns.push(JoinOutputColumn {
            side: match side {
                Side::Left => JoinSide::Left,
                Side::Right => JoinSide::Right,
            },
            column,
            name,
        });
    }
}

/// Classify the join select list: every non-key column is a plain column of
/// one side, and its select alias (or source name) becomes the output name.
fn join_payloads(
    projection: Option<&Projection>,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left: &IvmTable,
    right: &IvmTable,
    left_keys: &[String],
    right_keys: &[String],
    keep_right_keys: bool,
    reserved: &[String],
) -> Result<JoinPayloads> {
    let projection = projection.ok_or_else(|| {
        unsupported("a join view needs payload columns from the select list")
    })?;
    if !is_plain_projection(projection) {
        return Err(unsupported("computed columns in a join output"));
    }
    let mut payloads = JoinPayloads::default();
    for expr in &projection.expr {
        let column = column_of(expr)
            .ok_or_else(|| unsupported("join output must be plain columns"))?;
        let side =
            side_of(column, left_alias, right_alias, left, right).ok_or_else(|| {
                unsupported(format!(
                    "join output column {} is ambiguous; use distinct names or aliases",
                    column.name
                ))
            })?;
        let name = match expr {
            Expr::Alias(alias) => alias.name.clone(),
            _ => column.name.clone(),
        };
        let keys = match side {
            Side::Left => left_keys,
            Side::Right => right_keys,
        };
        if keys.contains(&column.name) {
            if side == Side::Right && keep_right_keys {
                // On an outer join the right key is NULL on padded rows, so
                // the preserved left key cannot stand in for it.
                payloads.push_right_key(column.name.clone(), &name, reserved);
            }
            continue;
        }
        payloads.push(side, column.name.clone(), name);
    }
    Ok(payloads)
}

/// Classify a pruned join schema whose projection the optimizer removed:
/// every field outside the join keys is a payload named after the field.
#[allow(clippy::too_many_arguments)]
fn join_payloads_from_fields(
    schema: &datafusion::common::DFSchema,
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left: &IvmTable,
    right: &IvmTable,
    left_keys: &[String],
    right_keys: &[String],
    keep_right_keys: bool,
    referenced: Option<&HashSet<(Option<String>, String)>>,
    reserved: &[String],
) -> Result<JoinPayloads> {
    let mut payloads = JoinPayloads::default();
    for (qualifier, field) in schema.iter() {
        let column = datafusion::common::Column::new(
            qualifier.map(|qualifier| qualifier.table().to_string()),
            field.name(),
        );
        // Attribute the field to its source side first: a payload on the left
        // may share its name with a key on the right (`a.v` vs `b.v`).
        let side =
            side_of(&column, left_alias, right_alias, left, right).ok_or_else(|| {
                unsupported(format!(
                    "join output column {} is ambiguous; use distinct names or aliases",
                    field.name()
                ))
            })?;
        match side {
            Side::Left if left_keys.contains(field.name()) => continue,
            Side::Right if right_keys.contains(field.name()) => {
                let referenced = referenced.is_none_or(|columns| {
                    let qualifier = qualifier.map(|q| q.to_string());
                    columns.contains(&(qualifier, field.name().clone()))
                        || columns.contains(&(None, field.name().clone()))
                });
                if keep_right_keys && referenced {
                    payloads.push_right_key(field.name().clone(), field.name(), reserved);
                }
                continue;
            }
            _ => {}
        }
        payloads.push(side, field.name().clone(), field.name().clone());
    }
    Ok(payloads)
}

/// Split the classified payloads into the compact payload pair or the wide
/// output column list.
fn compact_or_wide(
    mut payloads: JoinPayloads,
    key_names: &[String],
    shape: &str,
) -> Result<(String, String, Vec<JoinOutputColumn>, Vec<String>)> {
    if !payloads.materialized_right_key
        && payloads.left_count == 1
        && payloads.right_count == 1
    {
        let left_value = payloads.left_value.clone().expect("one left payload");
        let right_value = payloads.right_value.clone().expect("one right payload");
        // A renamed payload keeps its select name (a derived step materializes
        // it under that name); the untouched compact layout keeps the fixed
        // `left_value` / `right_value` names.
        let names = match (payloads.left_name.clone(), payloads.right_name.clone()) {
            (Some(left), Some(right)) if left != left_value || right != right_value => {
                vec![left, right]
            }
            _ => Vec::new(),
        };
        return Ok((left_value, right_value, Vec::new(), names));
    }
    if payloads.left_count == 0 || payloads.right_count == 0 {
        // An outer join may select only one side's payload; the join keys and
        // the other side's row identity still distinguish the rows.  A wide
        // output materializes those payloads directly.
        if payloads.output_columns.is_empty() {
            return Err(unsupported(format!(
                "a {shape} needs at least one payload column"
            )));
        }
        uniquify_wide_output_names(&mut payloads.output_columns, key_names);
        check_wide_output_names(&payloads.output_columns, key_names)?;
        return Ok((
            payloads.left_value.clone().unwrap_or_default(),
            payloads.right_value.clone().unwrap_or_default(),
            payloads.output_columns,
            Vec::new(),
        ));
    }
    uniquify_wide_output_names(&mut payloads.output_columns, key_names);
    check_wide_output_names(&payloads.output_columns, key_names)?;
    Ok((
        payloads.left_value.clone().expect("one left payload"),
        payloads.right_value.clone().expect("one right payload"),
        payloads.output_columns,
        Vec::new(),
    ))
}

/// The compact payload names the statement selected, when a rename makes
/// them differ from the payload columns: the derived-step rewrite then
/// materializes the columns under the select names.
fn compact_payload_names(
    payloads: &JoinPayloads,
    left_value: &str,
    right_value: &str,
) -> Vec<String> {
    match (payloads.left_name.clone(), payloads.right_name.clone()) {
        (Some(left), Some(right)) if left != left_value || right != right_value => {
            vec![left, right]
        }
        _ => Vec::new(),
    }
}

/// Give wide payloads distinct physical columns, keeping the first available
/// select name.  `reserved` names (join keys and separately carried keys) are
/// already taken, so a payload whose name collides with one is renamed by
/// side.  The mapping still resolves each projection field by its source side
/// and column.
pub(crate) fn uniquify_wide_output_names(
    output_columns: &mut [JoinOutputColumn],
    reserved: &[String],
) {
    let mut used: HashSet<String> = reserved.iter().cloned().collect();
    for column in output_columns.iter_mut() {
        if used.insert(column.name.clone()) {
            continue;
        }
        let side = match column.side {
            JoinSide::Left => "left",
            JoinSide::Right => "right",
        };
        let base = format!("__ivm_{side}_{}", column.name);
        let mut candidate = base.clone();
        let mut suffix = 1;
        while used.contains(&candidate) {
            candidate = format!("{base}_{suffix}");
            suffix += 1;
        }
        used.insert(candidate.clone());
        column.name = candidate;
    }
}

/// The wide output names must be unique and must not shadow reserved names.
pub(crate) fn check_wide_output_names(
    output_columns: &[JoinOutputColumn],
    reserved: &[String],
) -> Result<()> {
    let mut names = reserved.to_vec();
    for column in output_columns {
        if names.contains(&column.name) {
            return Err(unsupported(format!(
                "join output column {} is materialized twice; add distinct aliases",
                column.name
            )));
        }
        names.push(column.name.clone());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::test_helpers::*;

    #[tokio::test]
    async fn analyzes_quantified_comparisons() {
        // `x > ANY (S)` keeps a left row when some right row satisfies the
        // comparison: a theta semi join with no equality key.
        let analyzed = analyze_multi(
            "select k from src where v > any (select v from dim)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            join_keys,
            conditions,
            anti,
            ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert!(join_keys.is_empty());
        assert!(!anti);
        assert_eq!(
            conditions,
            vec![SemiAntiCondition {
                left_column: "v".to_string(),
                right_column: "v".to_string(),
                op: CompareOp::Gt,
                is_not_true: false,
            }]
        );

        // `x > ALL (S)` keeps a left row when no right row makes the
        // comparison false or unknown: an anti join on `IS NOT TRUE`.
        let analyzed = analyze_multi(
            "select k from src where v > all (select v from dim)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            conditions, anti, ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert!(anti);
        assert_eq!(conditions[0].op, CompareOp::Gt);
        assert!(conditions[0].is_not_true);

        // `NOT (x > ANY S)` is exactly `x <= ALL S`.
        let analyzed = analyze_multi(
            "select k from src where not (v > any (select v from dim))",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            conditions, anti, ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert!(anti);
        assert_eq!(conditions[0].op, CompareOp::Le);
        assert!(conditions[0].is_not_true);

        // A side filter and a correlated key beside the quantifier are kept.
        for (sql, keys) in [
            (
                "select k from src where g = 'x' and v > any (select v from dim)",
                Vec::<String>::new(),
            ),
            (
                "select k from src where v > any (select v from dim where dim.g = src.g)",
                vec!["g".to_string()],
            ),
        ] {
            let analyzed =
                analyze_multi(sql, vec![source_table("src"), source_table("dim")])
                    .await
                    .unwrap();
            let ViewSpec::SemiAnti {
                join_keys,
                left_filter,
                ..
            } = analyzed.spec
            else {
                panic!("expected a semi/anti spec");
            };
            assert_eq!(join_keys, keys, "{sql}");
            if keys.is_empty() {
                assert_eq!(
                    normalized(left_filter.as_deref()),
                    Some("g = 'x'".to_string())
                );
            }
        }

        // A quantifier below a disjunction keeps its mark-join plan: it is
        // rejected rather than mistranslated.
        assert!(
            analyze_multi(
                "select k from src where v > any (select v from dim) or g = 'x'",
                vec![source_table("src"), source_table("dim")],
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn analyzes_a_having_expression_aggregate() {
        // HAVING reads an aggregate form the select list does not carry: the
        // layout falls back to the multi-aggregate view, which materializes
        // every aggregate form as its own column.
        let analyzed = analyze_optimized(
            "select g, sum(v) from src group by g having sum(v * 2) > 10",
        )
        .await
        .unwrap();
        let ViewSpec::MultiAgg {
            aggregates, having, ..
        } = analyzed.spec
        else {
            panic!("expected a multi-aggregate spec");
        };
        assert_eq!(
            aggregates
                .iter()
                .map(|aggregate| aggregate.column.as_str())
                .collect::<Vec<_>>(),
            vec!["sum_v", "sum_value"]
        );
        let having = having.expect("a HAVING predicate");
        assert!(having.contains("sum_value"), "{having}");

        // The same aggregate form keeps the incremental sum/count view.
        let analyzed =
            analyze_optimized("select g, sum(v) from src group by g having sum(v) > 10")
                .await
                .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::SumCount { .. }));

        // A select-list expression aggregate keeps its canonical column: the
        // multi-aggregate view names every aggregate form after its call.
        let analyzed =
            analyze_optimized("select g, sum(v), sum(v * 2) as s2 from src group by g")
                .await
                .unwrap();
        let ViewSpec::MultiAgg { aggregates, .. } = analyzed.spec else {
            panic!("expected a multi-aggregate spec");
        };
        assert_eq!(
            aggregates
                .iter()
                .map(|aggregate| aggregate.column.as_str())
                .collect::<Vec<_>>(),
            vec!["sum_v", "sum_value"]
        );
    }

    #[tokio::test]
    async fn analyzes_left_aggregate_outputs() {
        // A computed select-list expression over the scalar subquery value:
        // the raw value stays materialized (named internally when the select
        // list does not carry it) and the expression appends a view column.
        let analyzed = analyze_multi(
            "select s.k, (select max(d.v) from dim d where d.k = s.k) * 2 + 1 \
             as m from src s",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::LeftAggregate {
            aggregate_column,
            output_columns,
            output_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left aggregate spec");
        };
        assert_eq!(aggregate_column, "__ivm_agg");
        assert_eq!(output_columns, vec!["k".to_string()]);
        assert_eq!(
            output_exprs,
            vec![LeftAggregateOutput {
                call: "((__ivm_right_agg * 2) + 1)".to_string(),
                column: "m".to_string(),
                result: "int64".to_string(),
            }]
        );

        // A computed output may also read the row's own columns; a left
        // column it reads is materialized by the runtime.
        let analyzed = analyze_multi(
            "select s.k, s.v + (select max(d.v) from dim d where d.k = s.k) \
             as m from src s",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::LeftAggregate {
            output_columns,
            output_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left aggregate spec");
        };
        assert_eq!(output_columns, vec!["k".to_string()]);
        assert_eq!(output_exprs.len(), 1);
        assert!(
            output_exprs[0].call.contains("__ivm_right_agg")
                && output_exprs[0].call.contains('v'),
            "{:?}",
            output_exprs[0].call
        );
        assert_eq!(output_exprs[0].column, "m");

        // The plain value keeps the user's alias.
        let analyzed = analyze_multi(
            "select s.k, (select max(d.v) from dim d where d.k = s.k) as m \
             from src s",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::LeftAggregate {
            aggregate_column,
            output_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left aggregate spec");
        };
        assert_eq!(aggregate_column, "m");
        assert!(output_exprs.is_empty());

        // A computed output must be aliased and may only compute over the
        // subquery value.
        for sql in [
            "select s.k, (select max(d.v) from dim d where d.k = s.k) + 1 \
             from src s",
            "select s.k, s.v + 1 as x, \
             (select max(d.v) from dim d where d.k = s.k) + 1 as m from src s",
        ] {
            assert!(
                analyze_multi(sql, vec![source_table("src"), source_table("dim")])
                    .await
                    .is_err(),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn probe_having_native() {
        for sql in [
            "select g, sum(v) from src group by g having sum(v) > (select max(v) from dim)",
            "select g, sum(v) from src group by g having sum(v) > (select max(d.v) from dim d where d.g = src.g)",
            "select g, sum(v) from src group by g having sum(v) > (select max(d.v) from dim d where d.g = src.g and d.v > 0)",
            "select g, sum(v), count(*) from src group by g having count(*) > (select count(*) from dim)",
            "select sum(v) from src having sum(v) > (select max(v) from dim)",
        ] {
            match analyze_multi(sql, vec![source_table("src"), source_table("dim")]).await
            {
                Ok(analyzed) => eprintln!("HAVING_OK {sql}:\n{:#?}\n", analyzed.spec),
                Err(error) => eprintln!("HAVING_ERR {sql}:\n{error}\n"),
            }
        }
    }

    #[tokio::test]
    async fn analyzes_having_subqueries() {
        // A global lookup aggregate (a cross join) and a per-key one (a
        // keyed join) both feed the recomputed groups before the predicate.
        let analyzed = analyze_multi(
            "select g, sum(v) from src group by g \
             having sum(v) > (select max(v) from dim)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::MultiAgg {
            having,
            having_lookup,
            ..
        } = analyzed.spec
        else {
            panic!("expected a multi-aggregate spec");
        };
        assert!(having.is_some());
        let lookup = having_lookup.expect("a HAVING lookup");
        assert_eq!(lookup.aggregate, "max(v)");
        assert!(lookup.join_keys.is_empty());
        assert_eq!(lookup.column, "__ivm_lookup");

        let analyzed = analyze_multi(
            "select g, sum(v) from src group by g \
             having sum(v) > (select max(d.v) from dim d where d.g = src.g)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::MultiAgg {
            group_keys,
            having_lookup,
            ..
        } = analyzed.spec
        else {
            panic!("expected a multi-aggregate spec");
        };
        assert_eq!(group_keys, vec!["g".to_string()]);
        let lookup = having_lookup.expect("a HAVING lookup");
        assert_eq!(lookup.aggregate, "max(v)");
        assert_eq!(lookup.join_keys, vec!["g".to_string()]);
        assert_eq!(lookup.right_keys, vec!["g".to_string()]);

        // An aliased group key keeps the alias in the lookup key.
        let analyzed = analyze_multi(
            "select g as bucket, sum(v) from src group by g \
             having sum(v) > (select max(d.v) from dim d where d.g = src.g)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::MultiAgg { having_lookup, .. } = analyzed.spec else {
            panic!("expected a multi-aggregate spec");
        };
        let lookup = having_lookup.expect("a HAVING lookup");
        assert_eq!(lookup.join_keys, vec!["bucket".to_string()]);

        // A lookup correlated on a non-group key stays rejected.
        for sql in [
            "select g, sum(v) from src group by g \
             having sum(v) > (select max(d.v) from dim d where d.k = src.k)",
            "select g, sum(v) from src group by g \
             having sum(v) > (select max(d.v) from dim d where d.g = src.g \
             and d.v > (select min(v) from dim))",
        ] {
            assert!(
                analyze_multi(sql, vec![source_table("src"), source_table("dim")])
                    .await
                    .is_err(),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn analyzes_semi_anti_subqueries() {
        // `WHERE EXISTS` / `NOT EXISTS` / `IN` decorrelate into LeftSemi /
        // LeftAnti joins over a correlated subquery alias.
        let analyzed = analyze_multi(
            "select a.k, a.g from a where exists (select 1 from b where b.k = a.k)",
            vec![source_table("a"), source_table("b")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            join_keys,
            conditions,
            output_columns,
            anti,
            ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert_eq!(join_keys, vec!["k".to_string()]);
        assert!(conditions.is_empty());
        assert_eq!(output_columns, vec!["k".to_string(), "g".to_string()]);
        assert!(!anti);

        let analyzed = analyze_multi(
            "select a.k, a.g from a where not exists (select 1 from b where b.k = a.k)",
            vec![source_table("a"), source_table("b")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti { anti, .. } = analyzed.spec else {
            panic!("expected a semi/anti spec");
        };
        assert!(anti);

        let analyzed = analyze_multi(
            "select a.k, a.g from a where a.k in (select b.k from b)",
            vec![source_table("a"), source_table("b")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti { anti, .. } = analyzed.spec else {
            panic!("expected a semi/anti spec");
        };
        assert!(!anti);

        // An extra comparison condition is kept.
        let analyzed = analyze_multi(
            "select a.k, a.g from a where exists \
             (select 1 from b where b.k = a.k and b.v > a.v)",
            vec![source_table("a"), source_table("b")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti { conditions, .. } = analyzed.spec else {
            panic!("expected a semi/anti spec");
        };
        assert!(!conditions.is_empty());
    }

    #[tokio::test]
    async fn analyzes_cross_joins() {
        // `CROSS JOIN` / `FROM a, b` plans as an inner join without `ON`.
        // The two sides need distinguishable column names (the payloads are
        // resolved by schema membership).
        let mut right = source_table("b");
        right.schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("rg", DataType::Utf8, false),
            Field::new("rv", DataType::Int64, false),
        ]));
        let analyzed = analyze_multi(
            "select a.v, b.rv from a cross join b",
            vec![source_table("a"), right.clone()],
        )
        .await
        .unwrap();
        let ViewSpec::CrossJoin {
            left_value,
            right_value,
            ..
        } = analyzed.spec
        else {
            panic!("expected a cross join spec");
        };
        assert_eq!(left_value, "v");
        assert_eq!(right_value, "rv");

        // Both sources must be keyed.
        let mut left = source_table("a");
        left.primary_keys.clear();
        assert!(
            analyze_multi(
                "select a.v, b.rv from a cross join b",
                vec![left, right.clone()]
            )
            .await
            .is_err()
        );

        // The comma spelling is the same shape.
        let analyzed =
            analyze_multi("select a.v, b.rv from a, b", vec![source_table("a"), right])
                .await
                .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::CrossJoin { .. }));
    }

    #[tokio::test]
    async fn probe_setop_vs_predicate_plans() {
        for sql in [
            "select g from src intersect all select g from dim",
            "select g from src except all select g from dim",
            "select g from src intersect select g from dim",
            "select g from src where exists (select 1 from dim where dim.g is not distinct from src.g)",
            "select g from src where not exists (select 1 from dim where dim.g is not distinct from src.g)",
        ] {
            let ctx = SessionContext::new();
            let table = || {
                Arc::new(MemTable::try_new(schema(), vec![vec![]]).unwrap())
                    as Arc<dyn datafusion::catalog::TableProvider>
            };
            ctx.register_table("src", table()).unwrap();
            ctx.register_table("dim", table()).unwrap();
            let plan = ctx.sql(sql).await.unwrap().logical_plan().clone();
            let optimized = ctx.state().optimize(&plan).unwrap();
            eprintln!("PROBE {sql}\n{}\n", optimized.display_indent());
        }
    }

    #[tokio::test]
    async fn analyzes_inner_join() {
        let analyzed =
            analyze_optimized("select a.k, a.v, b.v from src a join src b on a.k = b.k")
                .await
                .unwrap();
        assert_eq!(
            analyzed.spec,
            ViewSpec::Join {
                view_id: "view_1".to_string(),
                left_table_id: "table_src".to_string(),
                right_table_id: "table_src".to_string(),
                output_table_id: "table_mv".to_string(),
                join_keys: vec!["k".to_string()],
                right_keys: Vec::new(),
                key_exprs: JoinKeyExprs::default(),
                left_value: "v".to_string(),
                right_value: "v".to_string(),
                output_columns: Vec::new(),
                payload_names: Vec::new(),
                left_filter: None,
                right_filter: None,
                pair_filter: None,
                state_table_id: None,
                null_safe: false,
            }
        );
    }

    /// A source whose value column is nullable, so the optimizer keeps the
    /// `IS NOT DISTINCT FROM` keys instead of simplifying them away.
    fn nullable_key_source(name: &str) -> IvmTable {
        let mut table = source_table(name);
        table.schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("g", DataType::Utf8, false),
            Field::new("v", DataType::Int64, true),
        ]));
        table
    }

    /// The plan markers the chain analysis follows.  The optimizer keeps the
    /// marker uniform: a uniform null-safe chain keeps `NullEqualsNull` on
    /// every join (and is maintained that way), while a chain whose outer
    /// comparison is strict simplifies its inner null-safe join to strict as
    /// well.  A plan that mixed markers would be rejected (PLAN §10.172).
    #[tokio::test]
    async fn reads_the_null_safe_markers_of_a_chain() {
        use datafusion::common::NullEquality;
        let ctx = SessionContext::new();
        let table =
            datafusion::datasource::memory::MemTable::try_new(schema(), vec![vec![]])
                .unwrap();
        ctx.register_table("src", Arc::new(table)).unwrap();
        async fn markers(ctx: &SessionContext, sql: &str) -> Vec<bool> {
            let plan = ctx.sql(sql).await.unwrap().logical_plan().clone();
            let optimized = ctx.state().optimize(&plan).unwrap();
            let mut markers = Vec::new();
            optimized
                .apply(|node| {
                    if let LogicalPlan::Join(join) = node {
                        markers.push(join.null_equality == NullEquality::NullEqualsNull);
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .unwrap();
            markers
        }
        // The single maintained pair join.
        assert_eq!(
            markers(
                &ctx,
                "select a.k from src a join src b on a.k is not distinct from b.k"
            )
            .await,
            vec![true]
        );
        // A uniform chain keeps the marker on both joins.
        assert_eq!(
            markers(
                &ctx,
                "select a.k from src a join src b on a.k is not distinct from b.k \
                 join src c on b.v is not distinct from c.v"
            )
            .await,
            vec![true, true]
        );
        // A mixed chain loses the inner join's flag: the markers show the
        // outer join's setting on both nodes.
        assert_eq!(
            markers(
                &ctx,
                "select a.k from src a join src b on a.k is not distinct from b.k \
                 join src c on b.v = c.v"
            )
            .await,
            vec![false, false]
        );
        assert_eq!(
            markers(
                &ctx,
                "select a.k from src a join src b on a.k = b.k \
                 join src c on b.v is not distinct from c.v"
            )
            .await,
            vec![true, true]
        );
    }

    #[tokio::test]
    async fn analyzes_null_safe_inner_join() {
        // `IS NOT DISTINCT FROM` keys plan as a null-aware inner join: the
        // maintained pair join matches NULL keys with NULL keys.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.k from a join b on a.v is not distinct from b.v",
            vec![nullable_key_source("a"), nullable_key_source("b")],
        )
        .await
        .unwrap();
        let ViewSpec::Join {
            join_keys,
            null_safe,
            ..
        } = analyzed.spec
        else {
            panic!("expected a null-safe join spec");
        };
        assert_eq!(join_keys, vec!["v".to_string()]);
        assert!(null_safe);

        // A computed null-safe key is not maintained.
        assert!(
            analyze_multi(
                "select a.k, a.v, b.k from a join b \
                 on a.v + 1 is not distinct from b.v",
                vec![nullable_key_source("a"), nullable_key_source("b")],
            )
            .await
            .is_err()
        );

        // A uniformly null-safe chain is maintained with the flag; the
        // optimizer keeps the marker on every join.
        let analyzed = analyze_multi(
            "select a.k, a.v as av, b.v as bv, c.v as cv from a \
             join b on a.v is not distinct from b.v \
             join c on b.v is not distinct from c.v",
            vec![
                nullable_key_source("a"),
                nullable_key_source("b"),
                nullable_key_source("c"),
            ],
        )
        .await
        .unwrap();
        let ViewSpec::MultiJoin { null_safe, .. } = analyzed.spec else {
            panic!("expected a multi join");
        };
        assert!(null_safe);

        // A computed null-safe key is materialized by the chain and compared
        // null-safely.
        let analyzed = analyze_multi(
            "select a.k from a join b on a.k = b.k \
             join c on a.v + 1 is not distinct from c.v",
            vec![
                nullable_key_source("a"),
                nullable_key_source("b"),
                nullable_key_source("c"),
            ],
        )
        .await
        .unwrap();
        let ViewSpec::MultiJoin { null_safe, .. } = analyzed.spec else {
            panic!("expected a multi join");
        };
        assert!(null_safe);
    }

    #[tokio::test]
    async fn analyzes_null_safe_lookup_chains() {
        let analyzed = analyze_multi(
            "select a.k, a.v as av, b.v as bv, c.v as cv from a \
             left join b on a.v is not distinct from b.v \
             left join c on a.v is not distinct from c.v",
            vec![
                nullable_key_source("a"),
                nullable_key_source("b"),
                nullable_key_source("c"),
            ],
        )
        .await
        .unwrap();
        let ViewSpec::LookupChain {
            null_safe, steps, ..
        } = analyzed.spec
        else {
            panic!("expected a lookup chain");
        };
        assert!(null_safe);
        assert_eq!(steps.len(), 2);
    }

    #[tokio::test]
    async fn analyzes_null_safe_outer_joins() {
        // A LEFT JOIN whose right source is not keyed by the join keys is the
        // pair-keyed shape and keeps the null-safe flag.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.k from a left join b \
             on a.v is not distinct from b.v",
            vec![nullable_key_source("a"), nullable_key_source("b")],
        )
        .await
        .unwrap();
        let ViewSpec::LeftJoin { null_safe, .. } = analyzed.spec else {
            panic!("expected a left join spec");
        };
        assert!(null_safe);

        // A right source keyed by the join keys is the lookup shape: its keys
        // are a non-nullable primary key, so a NULL left key never matches and
        // the lookup keeps the strict semantics.
        let mut lookup = nullable_key_source("b");
        lookup.primary_keys = vec!["v".to_string()];
        let analyzed = analyze_multi(
            "select a.k, a.v, b.k from a left join b \
             on a.v is not distinct from b.v",
            vec![nullable_key_source("a"), lookup],
        )
        .await
        .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::LookupJoin { .. }));

        // A FULL JOIN keeps the flag too.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.k from a full join b \
             on a.v is not distinct from b.v",
            vec![nullable_key_source("a"), nullable_key_source("b")],
        )
        .await
        .unwrap();
        let ViewSpec::FullJoin { null_safe, .. } = analyzed.spec else {
            panic!("expected a full join spec");
        };
        assert!(null_safe);

        // A RIGHT JOIN is analyzed as the swapped LEFT join.
        let analyzed = analyze_multi(
            "select a.k AS ak, a.v, b.k AS bk from a right join b \
             on a.v is not distinct from b.v",
            vec![nullable_key_source("a"), nullable_key_source("b")],
        )
        .await
        .unwrap();
        let ViewSpec::LeftJoin { null_safe, .. } = analyzed.spec else {
            panic!("expected a swapped left join spec");
        };
        assert!(null_safe);

        // A computed null-safe key stays rejected.
        assert!(
            analyze_multi(
                "select a.k, a.v, b.k from a left join b \
                 on a.v + 1 is not distinct from b.v",
                vec![nullable_key_source("a"), nullable_key_source("b")],
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn analyzes_inner_join_with_right_key_names() {
        // An inner join may use differently named keys; the output keeps the
        // left names and neither key name is a payload.
        let mut right = source_table("b");
        right.primary_keys = vec!["rk".to_string()];
        right.schema = Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int64, false),
            Field::new("g", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let analyzed = analyze_multi(
            "select a.g, b.v from a join b on a.k = b.rk",
            vec![source_table("a"), right],
        )
        .await
        .unwrap();
        let ViewSpec::Join {
            join_keys,
            right_keys,
            left_value,
            right_value,
            ..
        } = analyzed.spec
        else {
            panic!("expected an inner join spec");
        };
        assert_eq!(join_keys, vec!["k".to_string()]);
        assert_eq!(right_keys, vec!["rk".to_string()]);
        assert_eq!(left_value, "g");
        assert_eq!(right_value, "v");

        // Same-named keys keep the compact form.
        let analyzed =
            analyze_optimized("select a.k, a.v, b.v from src a join src b on a.k = b.k")
                .await
                .unwrap();
        let ViewSpec::Join { right_keys, .. } = analyzed.spec else {
            panic!("expected an inner join spec");
        };
        assert!(right_keys.is_empty());
    }

    #[tokio::test]
    async fn analyzes_multi_cross_join() {
        // A keyless chain (`FROM a, b, c`) flattens into cross joins.
        let analyzed = analyze_optimized(
            "select a.k, b.g as bg, c.v as cv from src a, src b, src c",
        )
        .await
        .unwrap();
        let ViewSpec::MultiJoin {
            sources,
            keys,
            columns,
            ..
        } = analyzed.spec
        else {
            panic!("expected a multi join spec");
        };
        assert_eq!(sources.len(), 3);
        assert!(keys.is_empty());
        assert_eq!(columns.len(), 3);
        assert_eq!(columns[1].source, 1);
        assert_eq!(columns[2].name, "cv");

        // A mixed chain keeps the keyed step and cross joins the rest.
        let analyzed = analyze_optimized(
            "select a.k, b.g as bg, c.v as cv from src a join src b on a.k = b.k, src c",
        )
        .await
        .unwrap();
        let ViewSpec::MultiJoin { keys, .. } = analyzed.spec else {
            panic!("expected a multi join spec");
        };
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].right_source, 1);
    }

    #[tokio::test]
    async fn analyzes_wide_outer_joins() {
        // A wide lookup join materializes several columns per side.
        let analyzed = analyze_optimized(
            "select a.k, a.g, a.v, b.g as bg, b.v as bv from src a \
             left join src b on a.k = b.k",
        )
        .await
        .unwrap();
        let ViewSpec::LookupJoin {
            left_value,
            right_value,
            output_columns,
            ..
        } = analyzed.spec
        else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(left_value, "g");
        assert_eq!(right_value, "g");
        assert_eq!(output_columns.len(), 4);
        assert_eq!(output_columns[2].name, "bg");
        assert_eq!(output_columns[3].side, JoinSide::Right);

        // A wide full join.
        let analyzed = analyze_optimized(
            "select a.k, a.g, a.v, b.g as bg, b.v as bv from src a \
             full join src b on a.k = b.k",
        )
        .await
        .unwrap();
        let ViewSpec::FullJoin { output_columns, .. } = analyzed.spec else {
            panic!("expected a full join spec");
        };
        assert_eq!(output_columns.len(), 4);

        // A pair-keyed wide left join (the right side keyed by another
        // column).
        let dim = {
            let mut table = source_table("dim");
            table.primary_keys = vec!["v".to_string()];
            table
        };
        let analyzed = analyze_multi(
            "select a.k, a.g, a.v, b.g as bg, b.v as bv from src a \
             left join dim b on a.k = b.k",
            vec![source_table("src"), dim],
        )
        .await
        .unwrap();
        let ViewSpec::LeftJoin { output_columns, .. } = analyzed.spec else {
            panic!("expected a left join spec");
        };
        assert_eq!(output_columns.len(), 4);

        // One payload per side stays compact.
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v from src a left join src b on a.k = b.k",
        )
        .await
        .unwrap();
        let ViewSpec::LookupJoin { output_columns, .. } = analyzed.spec else {
            panic!("expected a lookup join spec");
        };
        assert!(output_columns.is_empty());
    }

    #[tokio::test]
    async fn wide_external_join_collision_reports_alias_diagnostic() {
        for unique_keys in [Vec::new(), vec!["g".to_string()]] {
            let left = source_table("f");
            let schema = Arc::new(Schema::new(vec![
                Field::new("k", DataType::Int64, false),
                Field::new("g", DataType::Utf8, false),
                Field::new("v", DataType::Int64, false),
            ]));
            let external = crate::external::ExternalSourceSpec {
                database: "default".to_string(),
                name: "d".to_string(),
                schema,
                unique_keys: unique_keys.clone(),
                kind: "test".to_string(),
                fingerprint: "test".to_string(),
            };
            let right = external.ivm_table();
            let ctx = SessionContext::new();
            let left_mem = MemTable::try_new(left.schema.clone(), vec![vec![]]).unwrap();
            let right_mem =
                MemTable::try_new(right.schema.clone(), vec![vec![]]).unwrap();
            ctx.register_table("f", Arc::new(left_mem)).unwrap();
            ctx.register_table("d", Arc::new(right_mem)).unwrap();
            let plan = ctx
                .sql("select f.v, d.k from f left join d on f.g = d.g")
                .await
                .unwrap()
                .logical_plan()
                .clone();
            let plan = crate::sql::normalize_quantified_comparisons(&plan).unwrap();
            let plan = crate::sql::restore_set_operation_joins(&plan).unwrap();
            let optimized = ctx.state().optimize(&plan).unwrap();
            let tables =
                HashMap::from([("f".to_string(), left), ("d".to_string(), right)]);
            let mut request = request();
            request
                .external_sources
                .insert(external.table_id(), external);
            let error = analyze_select(&optimized, &tables, &request).unwrap_err();
            assert!(
                error.to_string().contains("add a distinct SQL alias"),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn wide_lookup_reserves_carried_left_keys() {
        // The left primary key `k` is carried outside the payload columns, so
        // a right payload named `k` must be renamed even without an alias.
        let left = source_table("a");
        let mut right = source_table("b");
        right.schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("bg", DataType::Utf8, false),
            Field::new("w", DataType::Int64, false),
        ]));
        right.primary_keys = vec!["bg".to_string()];
        let analyzed = analyze_multi(
            "select a.k, a.v, b.k, b.w from a left join b on a.g = b.bg",
            vec![left, right],
        )
        .await
        .unwrap();
        let ViewSpec::LookupJoin { output_columns, .. } = analyzed.spec else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(
            output_columns,
            vec![
                JoinOutputColumn {
                    side: JoinSide::Left,
                    column: "v".to_string(),
                    name: "v".to_string(),
                },
                JoinOutputColumn {
                    side: JoinSide::Right,
                    column: "k".to_string(),
                    name: "__ivm_right_k".to_string(),
                },
                JoinOutputColumn {
                    side: JoinSide::Right,
                    column: "w".to_string(),
                    name: "w".to_string(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn analyzes_a_multi_join_with_a_computed_key() {
        // A join key may be an expression over exactly one of the flattened
        // sources: it is materialized under a hidden name.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v as bv, c.v as cv from src a \
             join src b on a.k = b.k \
             join src c on b.v + 1 = c.k",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::MultiJoin { keys, .. } = analyzed.spec else {
            panic!("expected a multi join spec");
        };
        assert_eq!(keys.len(), 2);
        assert!(keys[0].left_expr.is_none() && keys[0].right_expr.is_none());
        assert_eq!(keys[1].left_source, 1);
        assert_eq!(keys[1].left_column, join_key_expression_name(0));
        assert!(
            keys[1]
                .left_expr
                .as_deref()
                .is_some_and(|expr| expr.contains("v + 1")),
            "{:?}",
            keys[1].left_expr
        );
        assert_eq!(keys[1].right_source, 2);
        assert_eq!(keys[1].right_column, "k");
        assert!(keys[1].right_expr.is_none());

        // An expression spanning two sources stays rejected.
        let error = analyze_multi(
            "select a.k, a.v, b.v as bv, c.v as cv from src a \
             join src b on a.k = b.k \
             join src c on a.v + b.v = c.k",
            vec![source_table("src")],
        )
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("must read one of the joined sources"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn analyzes_lookup_chain() {
        // A left-deep chain of keyed 1:1 lookups over a base table.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v as bv, c.v as cv from src a \
             left join src b on b.k = a.k \
             join src c on c.k = a.k",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::LookupChain {
            sources,
            steps,
            output_columns,
            ..
        } = analyzed.spec
        else {
            panic!("expected a lookup chain spec");
        };
        assert_eq!(sources.len(), 3);
        assert_eq!(steps.len(), 2);
        assert!(steps[0].left && !steps[1].left);
        assert_eq!(steps[0].keys, vec!["k".to_string()]);
        assert_eq!(steps[0].right_keys, vec!["k".to_string()]);
        assert_eq!(output_columns.len(), 4);
        assert_eq!(output_columns[0].source, 0);
        assert_eq!(output_columns[2].source, 1);
        assert_eq!(output_columns[2].name, "bv");
        assert_eq!(output_columns[3].source, 2);
        assert_eq!(output_columns[3].name, "cv");

        // A step key may reference an earlier step's column.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v as bv, c.v as cv from src a \
             left join src b on b.k = a.k \
             left join src c on c.k = b.k",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::LookupChain { steps, .. } = analyzed.spec else {
            panic!("expected a lookup chain spec");
        };
        assert_eq!(steps[1].keys, vec!["k".to_string()]);
        assert_eq!(steps[1].key_sources, vec![1]);

        // A step joined on a non-key column is a 1:N lookup.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v as bv, c.v as cv from src a \
             left join src b on b.g = a.g \
             join src c on c.k = a.k",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::LookupChain { steps, .. } = analyzed.spec else {
            panic!("expected a lookup chain spec");
        };
        assert!(!steps[0].unique);
        assert!(steps[1].unique);

        // The key of a 1:N step may reference an earlier step.
        let analyzed = analyze_multi(
            "select a.k, b.v as bv, c.v as cv from src a \
             join src b on b.k = a.k \
             left join src c on c.v = b.v",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::LookupChain { steps, .. } = analyzed.spec else {
            panic!("expected a lookup chain spec");
        };
        assert!(steps[0].unique);
        assert!(!steps[1].unique);
        assert_eq!(steps[1].key_sources, vec![1]);

        // A right/full step stays rejected.
        for sql in [
            "select a.k, b.v as bv, c.v as cv from src a join src b on b.k = a.k \
             right join src c on c.k = a.k",
            "select a.k, b.v as bv, c.v as cv from src a join src b on b.k = a.k \
             full join src c on c.k = a.k",
        ] {
            let error = analyze_multi(sql, vec![source_table("src")])
                .await
                .unwrap_err();
            let message = format!("{error}");
            assert!(message.contains("lookup chain"), "{sql}: {message}");
        }
    }

    #[tokio::test]
    async fn analyzes_chain_payload_collisions() {
        // Two same-named source columns take part in the chain layout: the
        // later one is disambiguated deterministically.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v, c.v as cv from src a \
             left join src b on b.k = a.k \
             left join src c on c.k = b.k",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::LookupChain { output_columns, .. } = analyzed.spec else {
            panic!("expected a lookup chain spec");
        };
        let names = output_columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["k", "v", "v_1", "cv"]);
        let columns = output_columns
            .iter()
            .map(|column| column.column.as_str())
            .collect::<Vec<_>>();
        assert_eq!(columns, vec!["k", "v", "v", "v"]);
    }

    #[tokio::test]
    async fn analyzes_the_multi_join_source_cap() {
        use crate::runtime::{
            MAX_APPEND_ONLY_MULTI_JOIN_SOURCES, MAX_KEYED_MULTI_JOIN_SOURCES,
        };
        fn star(sources: usize) -> String {
            let mut sql = "select src1.k from src1".to_string();
            for index in 2..=sources {
                sql.push_str(&format!(" join src{index} on src{index}.k = src1.k"));
            }
            sql
        }
        fn tables(sources: usize, keyed: bool) -> Vec<IvmTable> {
            (1..=sources)
                .map(|index| {
                    let mut table = source_table(&format!("src{index}"));
                    if !keyed {
                        table.primary_keys.clear();
                    }
                    table
                })
                .collect()
        }
        // A keyed chain accepts the cap and rejects one source more.
        let analyzed = analyze_multi(
            &star(MAX_KEYED_MULTI_JOIN_SOURCES),
            tables(MAX_KEYED_MULTI_JOIN_SOURCES, true),
        )
        .await;
        assert!(analyzed.is_ok(), "{analyzed:?}");
        let error = analyze_multi(
            &star(MAX_KEYED_MULTI_JOIN_SOURCES + 1),
            tables(MAX_KEYED_MULTI_JOIN_SOURCES + 1, true),
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains(&format!(
                "at most {MAX_KEYED_MULTI_JOIN_SOURCES} keyed sources"
            )),
            "{error}"
        );
        // An append-only chain is rejected earlier (its refresh is an
        // inclusion-exclusion over the changed sources, so the SQL path only
        // maintains keyed chains; the runtime cap covers hand-built specs).
        let error = analyze_multi(
            &star(MAX_APPEND_ONLY_MULTI_JOIN_SOURCES + 1),
            tables(MAX_APPEND_ONLY_MULTI_JOIN_SOURCES + 1, false),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("has no primary key"), "{error}");
        // The append-only cap stays below the keyed one.
        const { assert!(MAX_APPEND_ONLY_MULTI_JOIN_SOURCES < MAX_KEYED_MULTI_JOIN_SOURCES) };
    }

    #[tokio::test]
    async fn analyzes_a_lookup_chain_with_computed_keys() {
        // A step key may be a scalar expression over one earlier source (the
        // left side) or over the step source itself (the right side); a
        // computed key is materialized under a hidden name.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v as bv, c.v as cv from src a \
             left join src b on b.k = a.k \
             left join src c on c.k = b.v + 1",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::LookupChain { steps, .. } = analyzed.spec else {
            panic!("expected a lookup chain spec");
        };
        assert_eq!(steps.len(), 2);
        let step = &steps[1];
        assert_eq!(step.keys, vec![join_key_expression_name(0)]);
        assert_eq!(step.key_sources, vec![1]);
        assert!(
            step.key_exprs.left[0].contains("v + 1"),
            "{:?}",
            step.key_exprs.left
        );
        // The right side is still the step's primary key, so one chain row
        // matches at most one step row (the computed left key does not make
        // the step 1:N).
        assert_eq!(step.right_keys, vec!["k".to_string()]);
        assert!(step.key_exprs.right[0].is_empty());
        assert!(step.unique);

        // A computed key on the step's own side must read the step source.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v as bv, c.v as cv from src a \
             left join src b on b.k = a.k \
             left join src c on b.k = c.v + 1",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::LookupChain { steps, .. } = analyzed.spec else {
            panic!("expected a lookup chain spec");
        };
        let step = &steps[1];
        assert_eq!(step.keys, vec!["k".to_string()]);
        // The hidden names are counted per step, so the first computed key of
        // a step is `join_key_expression_name(0)`.
        assert_eq!(step.right_keys, vec![join_key_expression_name(0)]);
        assert!(
            step.key_exprs.right[0].contains("v + 1"),
            "{:?}",
            step.key_exprs.right
        );

        // A step's computed right key over an earlier source stays rejected
        // (the step frame is where a right key is materialized).
        let error = analyze_multi(
            "select a.k, a.v, b.v as bv, c.v as cv from src a \
             left join src b on b.k = a.k \
             left join src c on b.k = a.v + 1",
            vec![source_table("src")],
        )
        .await
        .unwrap_err();
        // DataFusion may keep the condition as a step filter instead of an
        // `on` pair; either way the step is rejected with a clear message.
        assert!(error.to_string().contains("lookup chain step"), "{error}");
    }

    #[tokio::test]
    async fn analyzes_quantified_in_equivalents() {
        // `= ANY` is `IN` (a semi join) and `<> ALL` / `!= ALL` is `NOT IN`
        // (an anti join) by the SQL standard.
        let analyzed = analyze_multi(
            "select k from src where k = any (select k from dim)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            anti, join_keys, ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert!(!anti);
        assert_eq!(join_keys, vec!["k".to_string()]);

        for sql in [
            "select k from src where k <> all (select k from dim)",
            "select k from src where k != all (select k from dim)",
        ] {
            let analyzed =
                analyze_multi(sql, vec![source_table("src"), source_table("dim")])
                    .await
                    .unwrap();
            let ViewSpec::SemiAnti { anti, .. } = analyzed.spec else {
                panic!("expected a semi/anti spec");
            };
            assert!(anti, "{sql}");
        }

        // The remaining quantifiers are rewritten into EXISTS predicates and
        // maintained as theta semi/anti joins (see
        // `analyzes_quantified_comparisons`).
        let analyzed = analyze_multi(
            "select k from src where k > any (select k from dim)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::SemiAnti { .. }));
    }

    #[tokio::test]
    async fn analyzes_multi_join() {
        let analyzed = analyze_optimized(
            "select a.k, a.g, b.g as bg, c.v as cv from src a \
             join src b on a.k = b.k join src c on b.k = c.k",
        )
        .await
        .unwrap();
        let ViewSpec::MultiJoin {
            sources,
            keys,
            columns,
            conditions,
            ..
        } = analyzed.spec
        else {
            panic!("expected a multi join spec");
        };
        assert_eq!(sources.len(), 3);
        assert_eq!(
            keys,
            vec![
                MultiJoinKey {
                    left_source: 0,
                    left_column: "k".to_string(),
                    left_expr: None,
                    right_source: 1,
                    right_column: "k".to_string(),
                    right_expr: None,
                },
                MultiJoinKey {
                    left_source: 1,
                    left_column: "k".to_string(),
                    left_expr: None,
                    right_source: 2,
                    right_column: "k".to_string(),
                    right_expr: None,
                },
            ]
        );
        assert_eq!(
            columns,
            vec![
                MultiJoinColumn {
                    source: 0,
                    column: "k".to_string(),
                    name: "k".to_string(),
                },
                MultiJoinColumn {
                    source: 0,
                    column: "g".to_string(),
                    name: "g".to_string(),
                },
                MultiJoinColumn {
                    source: 1,
                    column: "g".to_string(),
                    name: "bg".to_string(),
                },
                MultiJoinColumn {
                    source: 2,
                    column: "v".to_string(),
                    name: "cv".to_string(),
                },
            ]
        );

        // Up to sixteen sources: nine aliases of the same table flatten into
        // one multi-way join.
        let mut sql = String::from("select t0.k");
        for index in 1..9 {
            sql.push_str(&format!(", t{index}.k as k{index}"));
        }
        sql.push_str(" from src t0");
        for index in 1..9 {
            sql.push_str(&format!(" join src t{index} on t{index}.k = t0.k"));
        }
        let analyzed = analyze_optimized(&sql).await.unwrap();
        let ViewSpec::MultiJoin { sources, .. } = analyzed.spec else {
            panic!("expected a multi join spec");
        };
        assert_eq!(sources.len(), 9);
        assert!(conditions.is_empty());

        // A cross-source condition and a side filter.
        let analyzed = analyze_optimized(
            "select a.k, b.g, c.v from src a join src b on a.k = b.k \
             join src c on b.k = c.k where a.g <> 'skip' and a.v < c.v",
        )
        .await
        .unwrap();
        let ViewSpec::MultiJoin {
            sources,
            conditions,
            ..
        } = analyzed.spec
        else {
            panic!("expected a multi join spec");
        };
        assert_eq!(sources[0].filter.as_deref(), Some("(g <> 'skip')"));
        assert_eq!(
            conditions,
            vec![MultiJoinCondition {
                left_source: 0,
                left_column: "v".to_string(),
                right_source: 2,
                right_column: "v".to_string(),
                op: CompareOp::Lt,
            }]
        );

        // A non-inner join in the tree becomes a lookup chain (see
        // analyzes_lookup_chain); a right or full step stays rejected.
        let analyzed = analyze_optimized(
            "select a.k, b.g, c.v from src a join src b on a.k = b.k \
             left join src c on b.k = c.k",
        )
        .await
        .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::LookupChain { .. }));
        assert!(
            analyze_optimized(
                "select a.k, b.g, c.v from src a join src b on a.k = b.k \
                 full join src c on b.k = c.k",
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn analyzes_wide_inner_join() {
        // More than one payload column per side materializes the select
        // columns under their select names.
        let analyzed = analyze_optimized(
            "select a.k, a.g, a.v, b.g as bg, b.v as bv from src a join src b on a.k = b.k",
        )
        .await
        .unwrap();
        let ViewSpec::Join {
            join_keys,
            left_value,
            right_value,
            output_columns,
            pair_filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected an inner join spec");
        };
        assert_eq!(join_keys, vec!["k".to_string()]);
        assert_eq!(left_value, "g");
        assert_eq!(right_value, "g");
        assert_eq!(
            output_columns,
            vec![
                JoinOutputColumn {
                    side: JoinSide::Left,
                    column: "g".to_string(),
                    name: "g".to_string(),
                },
                JoinOutputColumn {
                    side: JoinSide::Left,
                    column: "v".to_string(),
                    name: "v".to_string(),
                },
                JoinOutputColumn {
                    side: JoinSide::Right,
                    column: "g".to_string(),
                    name: "bg".to_string(),
                },
                JoinOutputColumn {
                    side: JoinSide::Right,
                    column: "v".to_string(),
                    name: "bv".to_string(),
                },
            ]
        );
        assert!(pair_filter.is_none());

        // A non-equality condition over the wide payloads maps to the
        // intermediate column names.
        let analyzed = analyze_optimized(
            "select a.k, a.g, a.v, b.g as bg, b.v as bv from src a \
             join src b on a.k = b.k and a.v < b.v",
        )
        .await
        .unwrap();
        let ViewSpec::Join { pair_filter, .. } = analyzed.spec else {
            panic!("expected an inner join spec");
        };
        assert_eq!(
            normalized(pair_filter.as_deref()).as_deref(),
            Some("__left_v < __right_bv")
        );

        // A side without a payload becomes the membership shape when the
        // right side is keyed by the join key: the match is unique, so the
        // view is exactly the left rows that have one (the select list's
        // `b.k` equals the left's `k` under the join condition).
        let analyzed = analyze_optimized(
            "select a.k, a.g, a.v, b.k from src a join src b on a.k = b.k",
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            anti,
            output_columns,
            ..
        } = analyzed.spec
        else {
            panic!("expected the semi shape");
        };
        assert!(!anti);
        assert_eq!(output_columns, vec!["k", "g", "v"]);

        // The mirror shape: only the right side is selected, so the left row
        // identity becomes the left payload.
        let analyzed = analyze_optimized("select b.v from src a join src b on a.k = b.k")
            .await
            .unwrap();
        let ViewSpec::Join {
            left_value,
            right_value,
            ..
        } = analyzed.spec
        else {
            panic!("expected a pair join spec");
        };
        assert_eq!(left_value, "k");
        assert_eq!(right_value, "v");
    }

    #[tokio::test]
    async fn analyzes_wide_cross_join() {
        let analyzed = analyze_optimized(
            "select a.g, a.v, b.g as bg, b.v as bv from src a cross join src b",
        )
        .await
        .unwrap();
        let ViewSpec::CrossJoin { output_columns, .. } = analyzed.spec else {
            panic!("expected a cross join spec");
        };
        assert_eq!(output_columns.len(), 4);
        assert_eq!(output_columns[2].name, "bg");

        // A cross-side predicate maps to the wide pair filter.
        let analyzed = analyze_optimized(
            "select a.g, a.v, b.g as bg, b.v as bv from src a cross join src b \
             where a.v < b.v",
        )
        .await
        .unwrap();
        let ViewSpec::CrossJoin { pair_filter, .. } = analyzed.spec else {
            panic!("expected a cross join spec");
        };
        assert_eq!(
            normalized(pair_filter.as_deref()).as_deref(),
            Some("__left_v < __right_bv")
        );
    }

    #[tokio::test]
    async fn analyzes_a_left_join_with_only_a_right_payload() {
        let analyzed = analyze_multi(
            "select a.k, b.v from a left join b on a.k = b.k",
            vec![source_table("a"), source_table("b")],
        )
        .await
        .unwrap();
        // The right side is keyed by the join key, so the outer join uses the
        // lookup layout and carries the left primary keys itself.
        let ViewSpec::LookupJoin { output_columns, .. } = analyzed.spec else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(output_columns.len(), 1);
        assert_eq!(output_columns[0].side, JoinSide::Right);
        assert_eq!(output_columns[0].column, "v");
    }

    #[tokio::test]
    async fn analyzes_a_disjunctive_join_residual_as_a_pair_filter() {
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v as bv from a join b on a.k = b.k \
             where (a.g = 'x' and b.g = 'y') or (a.v > 1 and b.v < 3)",
            vec![source_table("a"), source_table("b")],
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
        let filter = normalized(pair_filter.as_deref()).unwrap_or_default();
        assert!(filter.contains(" OR "), "{filter}");
        assert!(
            output_columns
                .iter()
                .any(|column| column.name
                    == join_condition_column_name(JoinSide::Left, "g")),
            "{output_columns:?}"
        );
        assert!(
            output_columns
                .iter()
                .any(|column| column.name
                    == join_condition_column_name(JoinSide::Right, "g")),
            "{output_columns:?}"
        );
    }

    #[tokio::test]
    async fn renders_same_named_residual_payloads_with_final_names() {
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v from a join b on a.k = b.k and a.v + b.v > 70",
            vec![source_table("a"), source_table("b")],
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
        let right_v = output_columns
            .iter()
            .find(|column| column.side == JoinSide::Right && column.column == "v")
            .expect("right v payload");
        assert_eq!(right_v.name, "__ivm_right_v");
        let filter = normalized(pair_filter.as_deref()).unwrap_or_default();
        assert!(
            filter.contains("__left_v") && filter.contains("__right___ivm_right_v"),
            "the residual must use final wide names, got {filter} for {output_columns:?}"
        );

        // Distinct aliases keep their select names and resolve through them.
        let analyzed = analyze_multi(
            "select a.k, a.v as lv, b.v as rv from a join b \
             on a.k = b.k and a.v + b.v > 70",
            vec![source_table("a"), source_table("b")],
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
        let filter = normalized(pair_filter.as_deref()).unwrap_or_default();
        assert!(
            filter.contains("__left_lv") && filter.contains("__right_rv"),
            "the residual must use aliased wide names, got {filter} for {output_columns:?}"
        );
    }

    #[test]
    fn resolves_an_unqualified_ambiguous_join_column_from_the_other_side() {
        let left = source_table("a");
        let right = source_table("b");
        let left_expr = Expr::Column(Column::from_name("v"));
        let right_expr = Expr::Column(Column::new(Some(TableReference::bare("r")), "g"));
        let expr = Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(
            Box::new(left_expr),
            Operator::NotEq,
            Box::new(right_expr),
        ));
        let (left_column, right_column, op) =
            column_compare(&expr, None, Some("r"), &left, &right).unwrap();
        assert_eq!(left_column, "v");
        assert_eq!(right_column, "g");
        assert_eq!(op, CompareOp::Ne);
    }

    #[tokio::test]
    async fn analyzes_theta_joins() {
        // An inner join's non-equality condition over the payloads becomes a
        // pair filter on the joined pair.
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v from src a join src b on a.k = b.k and a.v < b.v",
        )
        .await
        .unwrap();
        let ViewSpec::Join {
            pair_filter,
            left_filter,
            right_filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected an inner join spec");
        };
        assert_eq!(
            normalized(pair_filter.as_deref()).as_deref(),
            Some("left_value < right_value")
        );
        assert!(left_filter.is_none() && right_filter.is_none());

        // A cross join's residual cross-side predicate is a pair filter too.
        let mut right = source_table("b");
        right.schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("rg", DataType::Utf8, false),
            Field::new("rv", DataType::Int64, false),
        ]));
        let analyzed = analyze_multi(
            "select a.v, b.rv from a cross join b where a.v < b.rv",
            vec![source_table("a"), right],
        )
        .await
        .unwrap();
        let ViewSpec::CrossJoin { pair_filter, .. } = analyzed.spec else {
            panic!("expected a cross join spec");
        };
        assert_eq!(
            normalized(pair_filter.as_deref()).as_deref(),
            Some("left_value < right_value")
        );

        // An equality key that is not a plain column becomes a computed key:
        // both sides are rendered, evaluated and stored under a hidden name.
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v as bv from src a join src b \
             on a.k = b.k and a.v + 1 = b.v",
        )
        .await
        .unwrap();
        let ViewSpec::Join {
            join_keys,
            key_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected an inner join spec");
        };
        assert_eq!(join_keys.len(), 2);
        assert_eq!(join_keys[1], join_key_expression_name(0));
        assert_eq!(key_exprs.left.len(), 2);
        assert!(key_exprs.left[0].is_empty() && key_exprs.right[0].is_empty());
        assert!(key_exprs.left[1].contains("v + 1"), "{:?}", key_exprs.left);
        assert_eq!(key_exprs.right[1], "v");

        // A condition over a column the select list does not carry
        // materializes that column as a hidden wide payload.
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v as bv from src a join src b \
             on a.k = b.k and a.g < b.g",
        )
        .await
        .unwrap();
        let ViewSpec::Join {
            output_columns,
            pair_filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected an inner join spec");
        };
        assert_eq!(output_columns.len(), 4);
        assert!(output_columns.iter().any(|column| {
            column.side == JoinSide::Left
                && column.column == "g"
                && column.name == join_condition_column_name(JoinSide::Left, "g")
        }));
        assert!(output_columns.iter().any(|column| {
            column.side == JoinSide::Right
                && column.column == "g"
                && column.name == join_condition_column_name(JoinSide::Right, "g")
        }));
        assert_eq!(
            normalized(pair_filter.as_deref()).as_deref(),
            Some("__left___ivm_cond_left_g < __right___ivm_cond_right_g")
        );
    }

    #[tokio::test]
    async fn analyzes_filtered_pair_joins() {
        // A CROSS JOIN may filter either side; the right fixture keeps the
        // column names distinguishable.
        let mut right = source_table("b");
        right.schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("rg", DataType::Utf8, false),
            Field::new("rv", DataType::Int64, false),
        ]));
        let analyzed = analyze_multi(
            "select a.v, b.rv from a cross join b where a.v > 1 and b.rv > 2",
            vec![source_table("a"), right.clone()],
        )
        .await
        .unwrap();
        let ViewSpec::CrossJoin {
            left_filter,
            right_filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a cross join spec");
        };
        assert_eq!(normalized(left_filter.as_deref()).as_deref(), Some("v > 1"));
        assert_eq!(
            normalized(right_filter.as_deref()).as_deref(),
            Some("rv > 2")
        );

        // A pair-keyed LEFT JOIN keeps its left-side filter (a right-side
        // WHERE would become an inner join); the right source must not be
        // keyed by the join keys for the pair shape.
        let mut pair_right = source_table("b");
        pair_right.primary_keys = vec!["v".to_string()];
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v from a left join b on a.k = b.k where a.v > 1",
            vec![source_table("a"), pair_right],
        )
        .await
        .unwrap();
        let ViewSpec::LeftJoin {
            left_filter,
            right_filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left join spec");
        };
        assert_eq!(normalized(left_filter.as_deref()).as_deref(), Some("v > 1"));
        assert!(right_filter.is_none());
    }

    #[tokio::test]
    async fn analyzes_filtered_semi_anti_inputs() {
        // The outer WHERE filters the left side and the subquery predicate
        // the right side; both are pushed below the semi/anti join.
        let analyzed = analyze_multi(
            "select a.k, a.v from a where a.v > 1 \
             and exists (select 1 from b where b.k = a.k and b.v > 2)",
            vec![source_table("a"), source_table("b")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            left_filter,
            right_filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert_eq!(normalized(left_filter.as_deref()).as_deref(), Some("v > 1"));
        assert_eq!(
            normalized(right_filter.as_deref()).as_deref(),
            Some("v > 2")
        );

        // The `IN` form with filters on both sides.
        let analyzed = analyze_multi(
            "select a.k from a where a.v > 5 \
             and a.k in (select b.k from b where b.v > 2)",
            vec![source_table("a"), source_table("b")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            left_filter,
            right_filter,
            anti,
            ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert!(!anti);
        assert_eq!(normalized(left_filter.as_deref()).as_deref(), Some("v > 5"));
        assert_eq!(
            normalized(right_filter.as_deref()).as_deref(),
            Some("v > 2")
        );
    }

    #[tokio::test]
    async fn analyzes_filtered_inner_join_inputs() {
        // Both sides of an inner join can be filtered; the predicates are
        // pushed below the join and kept on the spec.
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v from src a join src b on a.k = b.k \
             where a.v > 1 and b.v > 2",
        )
        .await
        .unwrap();
        let ViewSpec::Join {
            left_filter,
            right_filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected an inner join spec");
        };
        assert_eq!(normalized(left_filter.as_deref()).as_deref(), Some("v > 1"));
        assert_eq!(
            normalized(right_filter.as_deref()).as_deref(),
            Some("v > 2")
        );

        // The same through a filtered derived table.
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v from (select * from src where v > 1) a \
             join src b on a.k = b.k",
        )
        .await
        .unwrap();
        let ViewSpec::Join { left_filter, .. } = analyzed.spec else {
            panic!("expected an inner join spec");
        };
        assert_eq!(normalized(left_filter.as_deref()).as_deref(), Some("v > 1"));
    }

    #[tokio::test]
    async fn analyzes_a_filtered_cross_join() {
        // A cross-side predicate on a CROSS JOIN is evaluated on the joined
        // pair: every column of the join output classifies by its qualifier,
        // even when the two sides share the name.
        let analyzed = analyze_optimized(
            "select a.v, b.v from src a cross join src b where a.v < b.v",
        )
        .await
        .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::CrossJoin { .. }));
    }

    #[tokio::test]
    async fn a_lookup_key_that_is_also_the_primary_key_stays_a_lookup() {
        // The right side is keyed by the join key, so the shape is a lookup
        // even when the join key is also the left primary key: the layout
        // materializes it once, as the key (PLAN 10.143).
        let analyzed =
            analyze_optimized("select a.g, b.v from src a left join src b on b.k = a.k")
                .await
                .unwrap();
        let ViewSpec::LookupJoin {
            join_keys,
            left_value,
            right_value,
            ..
        } = analyzed.spec
        else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(join_keys, vec!["k".to_string()]);
        assert_eq!(left_value, "g");
        assert_eq!(right_value, "v");
    }

    #[tokio::test]
    async fn analyzes_a_lookup_join_with_a_computed_key() {
        // A computed left key still looks the right side up: it is
        // materialized as a hidden key while the right side is keyed by the
        // plain column its expression renders.
        let analyzed = analyze_optimized(
            "select a.k, a.g, b.v from src a left join src b on b.k = a.v + 1",
        )
        .await
        .unwrap();
        let ViewSpec::LookupJoin {
            join_keys,
            key_exprs,
            left_value,
            right_value,
            ..
        } = analyzed.spec
        else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(join_keys, vec![join_key_expression_name(0)]);
        assert!(key_exprs.left[0].contains("v + 1"), "{:?}", key_exprs.left);
        assert_eq!(key_exprs.right[0], "k");
        assert_eq!(left_value, "g");
        assert_eq!(right_value, "v");

        // A right side keyed by several columns, one of them computed on the
        // left, still looks up.
        let mut dim = source_table("dim");
        dim.primary_keys = vec!["k".to_string(), "v".to_string()];
        let analyzed = analyze_multi(
            "select a.k, a.g, b.g from src a left join dim b \
             on a.k = b.k and b.v = a.v + 1",
            vec![source_table("src"), dim],
        )
        .await
        .unwrap();
        let ViewSpec::LookupJoin {
            join_keys,
            key_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(
            join_keys,
            vec!["k".to_string(), join_key_expression_name(0)]
        );
        assert!(key_exprs.left[0].is_empty() && key_exprs.right[0].is_empty());
        assert!(key_exprs.left[1].contains("v + 1"), "{:?}", key_exprs.left);
        assert_eq!(key_exprs.right[1], "v");

        // A computed key whose right side is not keyed by it is a pair left
        // join; it maintains computed keys too (see
        // `analyzes_a_left_join_with_a_computed_key`).
        let analyzed = analyze_optimized(
            "select a.k, a.g, b.v from src a left join src b on b.v = a.k + 1",
        )
        .await
        .unwrap();
        assert!(matches!(analyzed.spec, ViewSpec::LeftJoin { .. }));

        // A wide lookup maintains the computed key too.
        let analyzed = analyze_optimized(
            "select a.k, a.g, a.v, b.g as bg, b.v as bv from src a \
             left join src b on b.k = a.v + 1",
        )
        .await
        .unwrap();
        let ViewSpec::LookupJoin {
            join_keys,
            key_exprs,
            output_columns,
            ..
        } = analyzed.spec
        else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(join_keys, vec![join_key_expression_name(0)]);
        assert!(key_exprs.left[0].contains("v + 1"), "{:?}", key_exprs.left);
        assert_eq!(output_columns.len(), 4);
    }

    #[tokio::test]
    async fn analyzes_a_single_sided_join_with_a_non_unique_right() {
        // The right side is keyed, but not by the join key: several matches
        // duplicate the left row, so the shape is a pair join that
        // materializes the right row identity as the right payload.
        let mut dim = source_table("dim");
        dim.primary_keys = vec!["v".to_string()];
        let analyzed = analyze_multi(
            "select a.k, a.v from src a join dim b on a.k = b.k",
            vec![source_table("src"), dim],
        )
        .await
        .unwrap();
        let ViewSpec::Join {
            left_value,
            right_value,
            ..
        } = analyzed.spec
        else {
            panic!("expected a pair join spec");
        };
        assert_eq!(left_value, "v");
        assert_eq!(right_value, "v");

        // The right side keyed by the join key stays the membership shape.
        let analyzed = analyze_optimized(
            "select a.k, a.g, a.v, b.k from src a join src b on a.k = b.k",
        )
        .await
        .unwrap();
        assert!(matches!(
            analyzed.spec,
            ViewSpec::SemiAnti { anti: false, .. }
        ));

        // A membership projection that selects no left primary key still
        // materializes that key: the semi/anti MV is keyed by it.
        let analyzed = analyze_multi(
            "select a.v from src a join src b on a.k = b.k",
            vec![source_table("src"), source_table("b")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti { output_columns, .. } = analyzed.spec else {
            panic!("expected a membership semi spec");
        };
        assert!(output_columns.contains(&"k".to_string()));
        assert!(output_columns.contains(&"v".to_string()));
    }

    #[tokio::test]
    async fn analyzes_a_left_join_with_a_computed_key() {
        // The right side is not keyed by the join keys, so the shape is a
        // pair left join; the computed key is materialized on its side.
        let mut dim = source_table("dim");
        dim.primary_keys = vec!["v".to_string()];
        let analyzed = analyze_multi(
            "select a.g, b.g from src a left join dim b on a.v + 1 = b.k",
            vec![source_table("src"), dim],
        )
        .await
        .unwrap();
        let ViewSpec::LeftJoin {
            join_keys,
            key_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left join spec");
        };
        assert_eq!(join_keys, vec![join_key_expression_name(0)]);
        assert!(key_exprs.left[0].contains("v + 1"), "{:?}", key_exprs.left);
        assert_eq!(key_exprs.right[0], "k");

        // The wide pair left join keeps the computed key too.
        let analyzed = analyze_multi(
            "select a.k, a.g, b.g as bg, b.v as bv from src a \
             left join dim b on a.v + 1 = b.k",
            vec![source_table("src"), {
                let mut dim = source_table("dim");
                dim.primary_keys = vec!["v".to_string()];
                dim
            }],
        )
        .await
        .unwrap();
        let ViewSpec::LeftJoin {
            key_exprs,
            output_columns,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left join spec");
        };
        assert!(key_exprs.left[0].contains("v + 1"), "{:?}", key_exprs.left);
        assert_eq!(output_columns.len(), 4);
    }

    #[tokio::test]
    async fn analyzes_a_full_join_with_a_computed_key() {
        let mut dim = source_table("dim");
        dim.primary_keys = vec!["v".to_string()];
        let analyzed = analyze_multi(
            "select a.g, b.g from src a full join dim b on a.v + 1 = b.k",
            vec![source_table("src"), dim],
        )
        .await
        .unwrap();
        let ViewSpec::FullJoin {
            join_keys,
            key_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a full join spec");
        };
        assert_eq!(join_keys, vec![join_key_expression_name(0)]);
        assert!(key_exprs.left[0].contains("v + 1"), "{:?}", key_exprs.left);
        assert_eq!(key_exprs.right[0], "k");
    }

    #[tokio::test]
    async fn analyzes_lookup_left_join() {
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v from src a left join src b on a.k = b.k",
        )
        .await
        .unwrap();
        assert_eq!(
            analyzed.spec,
            ViewSpec::LookupJoin {
                view_id: "view_1".to_string(),
                left_table_id: "table_src".to_string(),
                right_table_id: "table_src".to_string(),
                output_table_id: "table_mv".to_string(),
                join_keys: vec!["k".to_string()],
                right_keys: Vec::new(),
                key_exprs: JoinKeyExprs::default(),
                left_filter: None,
                right_filter: None,
                left_value: "v".to_string(),
                right_value: "v".to_string(),
                output_columns: Vec::new(),
                payload_names: Vec::new(),
                state_table_id: None,
            }
        );

        // A right side keyed by something else keeps the pairs keyed by both
        // row identities.
        let dim = {
            let mut table = source_table("dim");
            table.primary_keys = vec!["v".to_string()];
            table
        };
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v from src a left join dim b on a.k = b.k",
            vec![source_table("src"), dim.clone()],
        )
        .await
        .unwrap();
        assert_eq!(
            analyzed.spec,
            ViewSpec::LeftJoin {
                view_id: "view_1".to_string(),
                left_table_id: "table_src".to_string(),
                right_table_id: "table_dim".to_string(),
                output_table_id: "table_mv".to_string(),
                join_keys: vec!["k".to_string()],
                right_keys: Vec::new(),
                key_exprs: JoinKeyExprs::default(),
                left_value: "v".to_string(),
                right_value: "v".to_string(),
                output_columns: Vec::new(),
                payload_names: Vec::new(),
                identity_column: false,
                left_filter: None,
                right_filter: None,
                null_safe: false,
            }
        );

        // The right key may have a different name: a lookup join by a
        // foreign key.
        let mut names = source_table("dim");
        names.schema = Arc::new(Schema::new(vec![
            Field::new("rk", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]));
        names.primary_keys = vec!["rk".to_string()];
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v from src a left join dim b on a.k = b.rk",
            vec![source_table("src"), names.clone()],
        )
        .await
        .unwrap();
        assert_eq!(
            analyzed.spec,
            ViewSpec::LookupJoin {
                view_id: "view_1".to_string(),
                left_table_id: "table_src".to_string(),
                right_table_id: "table_dim".to_string(),
                output_table_id: "table_mv".to_string(),
                join_keys: vec!["k".to_string()],
                right_keys: vec!["rk".to_string()],
                key_exprs: JoinKeyExprs::default(),
                left_filter: None,
                right_filter: None,
                left_value: "v".to_string(),
                right_value: "v".to_string(),
                output_columns: Vec::new(),
                payload_names: Vec::new(),
                state_table_id: None,
            }
        );

        // A left-side filter is kept for the lookup join.
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v from src a left join src b on a.k = b.k where a.v > 1",
        )
        .await
        .unwrap();
        let ViewSpec::LookupJoin { left_filter, .. } = analyzed.spec else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(normalized(left_filter.as_deref()).as_deref(), Some("v > 1"));

        // A filtered right input is kept as well.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v from src a left join \
             (select * from dim where v > 1) b on a.k = b.k",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::LookupJoin { right_filter, .. } = analyzed.spec else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(
            normalized(right_filter.as_deref()).as_deref(),
            Some("v > 1")
        );

        // An unkeyed side is rejected.
        let mut unkeyed = source_table("dim2");
        unkeyed.primary_keys = Vec::new();
        assert!(
            analyze_multi(
                "select a.k, a.v, b.v from src a left join dim2 b on a.k = b.k",
                vec![source_table("src"), unkeyed],
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn analyzes_right_join() {
        // `A RIGHT JOIN B` keeps B's rows: the swapped lookup join.  The
        // padded side's selected key is materialized as its own nullable
        // column, and the payloads are aliased distinctly for the wide output.
        let analyzed = analyze_multi(
            "select a.k, a.v AS av, b.v AS bv from src a right join dim b \
             on a.k = b.k",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::LookupJoin {
            left_table_id,
            right_table_id,
            join_keys,
            output_columns,
            ..
        } = analyzed.spec
        else {
            panic!("expected a lookup join spec");
        };
        assert_eq!(left_table_id, "table_dim");
        assert_eq!(right_table_id, "table_src");
        assert_eq!(join_keys, vec!["k".to_string()]);
        assert_eq!(
            output_columns
                .iter()
                .map(|column| (column.side, column.column.as_str(), column.name.as_str()))
                .collect::<Vec<_>>(),
            vec![
                (JoinSide::Right, "k", "__ivm_right_key_k"),
                (JoinSide::Right, "v", "av"),
                (JoinSide::Left, "v", "bv"),
            ]
        );

        // When the swapped right side is not keyed by the join keys the
        // pair-keyed left join is used.
        let dim = {
            let mut table = source_table("dim");
            table.primary_keys = vec!["v".to_string()];
            table
        };
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v from dim b right join src a on a.k = b.k",
            vec![source_table("src"), dim],
        )
        .await
        .unwrap();
        let ViewSpec::LeftJoin {
            left_table_id,
            right_table_id,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left join spec");
        };
        assert_eq!(left_table_id, "table_src");
        assert_eq!(right_table_id, "table_dim");
    }

    #[tokio::test]
    async fn analyzes_full_join() {
        let analyzed = analyze_optimized(
            "select a.k, a.v, b.v from src a full join src b on a.k = b.k",
        )
        .await
        .unwrap();
        assert_eq!(
            analyzed.spec,
            ViewSpec::FullJoin {
                identity_column: false,
                view_id: "view_1".to_string(),
                left_table_id: "table_src".to_string(),
                right_table_id: "table_src".to_string(),
                output_table_id: "table_mv".to_string(),
                join_keys: vec!["k".to_string()],
                right_keys: Vec::new(),
                key_exprs: JoinKeyExprs::default(),
                left_value: "v".to_string(),
                right_value: "v".to_string(),
                output_columns: Vec::new(),
                payload_names: Vec::new(),
                left_filter: None,
                right_filter: None,
                null_safe: false,
            }
        );

        // Differently named keys and filtered derived tables are supported.
        let analyzed = analyze_multi(
            "select a.k, a.v, b.g from src a full join dim b on a.k = b.v",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::FullJoin {
            join_keys,
            right_keys,
            ..
        } = analyzed.spec
        else {
            panic!("expected a full join spec");
        };
        assert_eq!(join_keys, vec!["k".to_string()]);
        assert_eq!(right_keys, vec!["v".to_string()]);
        let analyzed = analyze_multi(
            "select a.k, a.v, b.v from (select * from src where v > 1) a \
             full join (select * from dim where v < 9) b on a.k = b.k",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::FullJoin {
            left_filter,
            right_filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a full join spec");
        };
        assert_eq!(normalized(left_filter.as_deref()).as_deref(), Some("v > 1"));
        assert_eq!(
            normalized(right_filter.as_deref()).as_deref(),
            Some("v < 9")
        );

        // Both sides must be keyed.
        let mut unkeyed = source_table("dim");
        unkeyed.primary_keys = Vec::new();
        assert!(
            analyze_multi(
                "select a.k, a.v, b.v from src a full join dim b on a.k = b.k",
                vec![source_table("src"), unkeyed],
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn analyzes_correlated_scalar_subquery() {
        // A correlated scalar subquery plans as a semi join against one
        // aggregate row per correlated key.
        let analyzed = analyze_multi(
            "select k, v from src s where v > \
             (select avg(u.v) from src u where u.k = s.k)",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            join_keys,
            right_keys,
            right_aggregate,
            match_predicate,
            anti,
            ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert_eq!(join_keys, vec!["k".to_string()]);
        assert_eq!(right_keys, vec!["k".to_string()]);
        assert!(!anti);
        let call = right_aggregate.expect("aggregate call");
        assert!(call.contains("avg"), "{call}");
        let predicate = normalized(match_predicate.as_deref()).unwrap();
        assert!(predicate.contains(IVM_RIGHT_AGG_COLUMN), "{predicate}");
        assert!(predicate.contains('>'), "{predicate}");

        // The correlated key may have another name and both sides may be
        // computed.
        let analyzed = analyze_multi(
            "select k, v from src s where v * 2 > \
             (select max(u.v) from src u where u.g = s.g) + 1",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            join_keys,
            right_keys,
            right_aggregate,
            match_predicate,
            ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert_eq!(join_keys, vec!["g".to_string()]);
        assert_eq!(right_keys, vec!["g".to_string()]);
        assert!(right_aggregate.unwrap().contains("max"));
        assert!(
            normalized(match_predicate.as_deref())
                .unwrap()
                .contains(IVM_RIGHT_AGG_COLUMN)
        );

        // A subquery filter is kept; the computed select-list form is not a
        // semi join.
        assert!(
            analyze_multi(
                "select k, v from src s where v > \
                 (select avg(u.v) from src u where u.k = s.k and u.v > 1)",
                vec![source_table("src")],
            )
            .await
            .is_ok()
        );
        assert!(
            analyze_multi(
                "select (select avg(u.v) from src u where u.k = s.k) + 1 as m from src s",
                vec![source_table("src")],
            )
            .await
            .is_err()
        );

        // A select-list correlated scalar subquery is a left aggregate view.
        let analyzed = analyze_multi(
            "select k, v, (select avg(u.v) from src u where u.k = s.k) as m from src s",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::LeftAggregate {
            join_keys,
            right_keys,
            aggregate_column,
            output_columns,
            right_aggregate,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left aggregate spec");
        };
        assert_eq!(join_keys, vec!["k".to_string()]);
        assert_eq!(right_keys, vec!["k".to_string()]);
        assert_eq!(aggregate_column, "m");
        assert_eq!(output_columns, vec!["k".to_string(), "v".to_string()]);
        assert!(right_aggregate.contains("avg"), "{right_aggregate}");
    }

    #[tokio::test]
    async fn analyzes_correlated_count_subqueries() {
        // A COUNT comparison: DataFusion guards the empty set, and the
        // maintained predicate evaluates the guard over the aggregate column,
        // which a key without rows pads with NULL.
        let analyzed = analyze_multi(
            "select s.k, s.g, s.v from src s \
             where s.v > (select count(u.v) from src u where u.k = s.k)",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            right_aggregate,
            match_predicate,
            ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert_eq!(right_aggregate.as_deref(), Some("count(v)"));
        let predicate = match_predicate.expect("a match predicate");
        assert!(predicate.contains("__ivm_right_agg"), "{predicate}");
        assert!(predicate.contains("IS NULL"), "{predicate}");

        // COUNT(*): the empty set is zero rows.
        let analyzed = analyze_multi(
            "select s.k, s.g, s.v from src s \
             where s.v > (select count(*) from src u where u.k = s.k)",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            right_aggregate, ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert_eq!(right_aggregate.as_deref(), Some("count(1)"));

        // COUNT(DISTINCT): the two-level rewrite resolves back to the
        // distinct expression.
        let analyzed = analyze_multi(
            "select s.k, s.g, s.v from src s \
             where s.v > (select count(distinct u.v) from src u where u.k = s.k)",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti {
            right_aggregate, ..
        } = analyzed.spec
        else {
            panic!("expected a semi/anti spec");
        };
        assert_eq!(right_aggregate.as_deref(), Some("count(distinct v)"));

        // The select-list COUNT family is maintained by the left-aggregate
        // view: the value counts zero for a key without rows.
        let analyzed = analyze_multi(
            "select s.k, (select count(u.v) from src u where u.k = s.k) as c \
             from src s",
            vec![source_table("src")],
        )
        .await
        .unwrap();
        let ViewSpec::LeftAggregate {
            count_zero,
            aggregate_column,
            ..
        } = analyzed.spec
        else {
            panic!("expected a left aggregate spec");
        };
        assert!(count_zero);
        assert_eq!(aggregate_column, "c");
    }

    #[tokio::test]
    async fn analyzes_semi_and_anti_joins() {
        let analyzed = analyze_optimized(
            "select a.k, a.v from src a where exists (select 1 from src b where b.k = a.k)",
        )
        .await
        .unwrap();
        assert_eq!(
            analyzed.spec,
            ViewSpec::SemiAnti {
                view_id: "view_1".to_string(),
                left_table_id: "table_src".to_string(),
                right_table_id: "table_src".to_string(),
                mv_table_id: "table_mv".to_string(),
                join_keys: vec!["k".to_string()],
                conditions: Vec::new(),
                output_columns: vec!["k".to_string(), "v".to_string()],
                anti: false,
                left_filter: None,
                right_filter: None,
                null_safe: false,
                count_mode: false,
                right_aggregate: None,
                right_keys: Vec::new(),
                match_predicate: None,
            }
        );

        let analyzed = analyze_optimized(
            "select a.k, a.v from src a where not exists (select 1 from src b where b.k = a.k)",
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti { anti, .. } = analyzed.spec else {
            panic!("expected a semi/anti spec");
        };
        assert!(anti);
    }

    #[tokio::test]
    async fn analyzes_semi_join_with_extra_conditions() {
        let analyzed = analyze_optimized(
            "select a.k, a.v from src a where exists (select 1 from src b where b.k = a.k and b.v < a.v)",
        )
        .await
        .unwrap();
        let ViewSpec::SemiAnti { conditions, .. } = analyzed.spec else {
            panic!("expected a semi/anti spec");
        };
        // `b.v < a.v` is normalized to `a.v > b.v`.
        assert_eq!(
            conditions,
            vec![SemiAntiCondition {
                left_column: "v".to_string(),
                right_column: "v".to_string(),
                op: CompareOp::Gt,
                is_not_true: false,
            }]
        );
    }
}
