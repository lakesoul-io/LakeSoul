// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The row projection / `SELECT DISTINCT` analyzer.

use super::*;

/// Plain `SELECT DISTINCT`: a grouping without aggregate functions, which the
/// count-only sum/count shape maintains (`count_v = 0` drops the group).
pub(super) fn analyze_distinct_rows(
    distinct: &Distinct,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    let Distinct::All(input) = distinct else {
        return Err(unsupported("DISTINCT ON"));
    };
    if let LogicalPlan::Union(union) = peel(input) {
        return analyze_union_distinct(union, tables, request);
    }
    let (source, filter) = collect_filtered_source(input, tables, "SELECT DISTINCT")?;
    let group_keys = input
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    if group_keys.is_empty() {
        return Err(unsupported("SELECT DISTINCT needs at least one column"));
    }
    Ok(ViewSpec::SumCount {
        view_id: request.view_id.clone(),
        source_table_id: source.table_id.clone(),
        mv_table_id: request.mv_table_id.clone(),
        group_keys,
        group_exprs: Vec::new(),
        value_column: None,
        value_expr: None,
        count_column: None,
        aggregate_filter: None,
        filter,
        having: None,
        average: false,
    })
}

/// A projection (and optional filters) of one source table.
pub(super) fn analyze_row(
    plan: &LogicalPlan,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Result<ViewSpec> {
    let mut scalars = Vec::new();
    let mut scalar_values = Vec::new();
    let mut direction_poisoned = false;
    let (source, output_columns, output_exprs, filter) = collect_row(
        plan,
        tables,
        &mut scalars,
        &mut scalar_values,
        &mut direction_poisoned,
    )?;
    if !scalars.is_empty() && source.primary_keys.is_empty() {
        return Err(unsupported(
            "a scalar subquery in a filter needs a keyed source",
        ));
    }
    // A keyed source identifies its rows by the primary keys, so a projection
    // that omits one (a select list over one side of a derived step, say)
    // materializes it too - the top-k layout does the same.
    let mut output_columns = output_columns.unwrap_or_default();
    let mut output_exprs = output_exprs;
    // A derived `SELECT *` over another derived step also sees its internal
    // bookkeeping columns; they are never part of the logical output.
    if !output_columns.is_empty() {
        let mut kept_columns = Vec::with_capacity(output_columns.len());
        let mut kept_exprs = Vec::with_capacity(output_exprs.len());
        for (index, column) in output_columns.iter().enumerate() {
            if column.eq_ignore_ascii_case(crate::runtime::IVM_ROW_KINDS_COLUMN)
                || column.eq_ignore_ascii_case(crate::runtime::IVM_EPOCH_COLUMN)
            {
                continue;
            }
            kept_columns.push(column.clone());
            if !output_exprs.is_empty() {
                kept_exprs.push(output_exprs[index].clone());
            }
        }
        output_columns = kept_columns;
        output_exprs = kept_exprs;
    }
    if !output_columns.is_empty() {
        for key in &source.primary_keys {
            if !output_columns.contains(key) {
                output_columns.push(key.clone());
                if !output_exprs.is_empty() {
                    output_exprs.push(key.clone());
                }
            }
        }
    }
    // Record which bound inputs the MV carries unchanged under their source
    // names; only those may be evaluated directly against MV rows.
    for value in &mut scalar_values {
        let Some(comparison) = value.comparison.as_mut() else {
            continue;
        };
        let unchanged = comparison
            .columns
            .iter()
            .filter(|column| {
                if output_columns.is_empty() {
                    return source.schema.field_with_name(column).is_ok();
                }
                let Some(index) = output_columns
                    .iter()
                    .position(|candidate| candidate == *column)
                else {
                    return false;
                };
                if output_exprs.is_empty() {
                    return true;
                }
                output_exprs
                    .get(index)
                    .is_some_and(|expression| expression == *column)
            })
            .cloned()
            .collect::<Vec<_>>();
        comparison.unchanged_columns = unchanged;
    }
    Ok(ViewSpec::Row {
        view_id: request.view_id.clone(),
        source_table_id: source.table_id.clone(),
        mv_table_id: request.mv_table_id.clone(),
        output_columns,
        output_exprs,
        filter,
        scalar: if scalars.is_empty() {
            None
        } else {
            Some(RowScalarSpec {
                tables: scalars,
                values: if direction_poisoned {
                    Vec::new()
                } else {
                    scalar_values
                },
            })
        },
    })
}

pub(super) fn collect_row(
    plan: &LogicalPlan,
    tables: &HashMap<String, IvmTable>,
    scalars: &mut Vec<ScalarTableSpec>,
    scalar_values: &mut Vec<RowScalarValueSpec>,
    direction_poisoned: &mut bool,
) -> Result<RowParts> {
    match peel(plan) {
        LogicalPlan::Projection(projection) => {
            let (source, _, _, filter) = collect_row(
                &projection.input,
                tables,
                scalars,
                scalar_values,
                direction_poisoned,
            )?;
            let mut names = Vec::with_capacity(projection.expr.len());
            let mut exprs = Vec::with_capacity(projection.expr.len());
            for expr in &projection.expr {
                // Display aliases wrap the actual expression; the outermost
                // alias names the materialized column.
                let mut inner = expr;
                let mut alias = None;
                while let Expr::Alias(nested) = inner {
                    if alias.is_none() {
                        alias = Some(nested.name.clone());
                    }
                    inner = &nested.expr;
                }
                match inner {
                    Expr::Column(column) => {
                        let name = alias.unwrap_or_else(|| column.name.clone());
                        names.push(name);
                        exprs.push(column.name.clone());
                    }
                    other => {
                        // A cast to the source column's own physical type is
                        // the identity; keep it a plain key projection so a
                        // keyed step does not materialize a duplicate key.
                        if let Some(column) = identity_cast_column(other, &source) {
                            let name = alias.unwrap_or_else(|| column.to_string());
                            names.push(name);
                            exprs.push(column.to_string());
                            continue;
                        }
                        if contains_scalar_subquery(other) {
                            return Err(unsupported(
                                "a scalar subquery in the select list",
                            ));
                        }
                        let name = alias.ok_or_else(|| {
                            unsupported("computed projection columns need an alias")
                        })?;
                        names.push(name);
                        exprs.push(render_filter(other)?);
                    }
                }
            }
            // Plain projections stay compact: the expressions default to the
            // output columns themselves.
            if names == exprs {
                exprs.clear();
            }
            Ok((source, Some(names), exprs, filter))
        }
        LogicalPlan::Filter(filter) => {
            let (source, output_columns, output_exprs, previous) = collect_row(
                &filter.input,
                tables,
                scalars,
                scalar_values,
                direction_poisoned,
            )?;
            let filter = Some(combine_filter(
                previous,
                render_scalar_filter(
                    &filter.predicate,
                    tables,
                    scalars,
                    scalar_values,
                    direction_poisoned,
                )?,
            ));
            Ok((source, output_columns, output_exprs, filter))
        }
        LogicalPlan::TableScan(scan) => {
            let source = resolve_table(tables, &scan.table_name)?.clone();
            // The optimizer pushes the projection into the scan, so the
            // scanned columns define the row view's output columns.
            let output_columns = scan.projection.as_ref().map(|_| {
                scan.projected_schema
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect::<Vec<_>>()
            });
            Ok((
                source,
                output_columns,
                Vec::new(),
                scalar_scan_filter(
                    &scan.filters,
                    tables,
                    scalars,
                    scalar_values,
                    direction_poisoned,
                )?,
            ))
        }
        other if derived_sourceable(other) => {
            Err(derived_source_error("a row shape", other))
        }
        other => Err(unsupported(format!("row shape over {}", plan_label(other)))),
    }
}

/// The source column under a cast to the column's own physical type.
fn identity_cast_column<'a>(expr: &'a Expr, source: &IvmTable) -> Option<&'a str> {
    let Expr::Cast(cast) = expr else {
        return None;
    };
    let Expr::Column(column) = cast.expr.as_ref() else {
        return None;
    };
    let field = source.schema.field_with_name(&column.name).ok()?;
    (crate::table::normalize_data_type(cast.field.data_type())
        == crate::table::normalize_data_type(field.data_type()))
    .then_some(column.name.as_str())
}

/// Whether an expression contains an uncorrelated scalar subquery.
fn contains_scalar_subquery(expr: &Expr) -> bool {
    expr.exists(|node| Ok(matches!(node, Expr::ScalarSubquery(_))))
        .unwrap_or(false)
}

/// The predicates DataFusion pushed into a table scan, with scalar subqueries.
fn scalar_scan_filter(
    filters: &[Expr],
    tables: &HashMap<String, IvmTable>,
    scalars: &mut Vec<ScalarTableSpec>,
    scalar_values: &mut Vec<RowScalarValueSpec>,
    direction_poisoned: &mut bool,
) -> Result<Option<String>> {
    let mut filter: Option<String> = None;
    for predicate in filters {
        filter = Some(combine_filter(
            filter,
            render_scalar_filter(
                predicate,
                tables,
                scalars,
                scalar_values,
                direction_poisoned,
            )?,
        ));
    }
    Ok(filter)
}

/// Render a filter whose conjuncts may compare against an uncorrelated scalar
/// subquery (`v > (SELECT AVG(v) FROM dim)`).
fn render_scalar_filter(
    expr: &Expr,
    tables: &HashMap<String, IvmTable>,
    scalars: &mut Vec<ScalarTableSpec>,
    scalar_values: &mut Vec<RowScalarValueSpec>,
    direction_poisoned: &mut bool,
) -> Result<String> {
    let mut terms = Vec::new();
    for conjunct in split_conjunction(expr) {
        terms.push(render_scalar_term(
            conjunct,
            tables,
            scalars,
            scalar_values,
            direction_poisoned,
        )?);
    }
    Ok(terms.join(" AND "))
}

/// One filter conjunct: either a plain predicate or a comparison against one
/// scalar subquery.
fn render_scalar_term(
    expr: &Expr,
    tables: &HashMap<String, IvmTable>,
    scalars: &mut Vec<ScalarTableSpec>,
    scalar_values: &mut Vec<RowScalarValueSpec>,
    direction_poisoned: &mut bool,
) -> Result<String> {
    if !contains_scalar_subquery(expr) {
        return render_filter(expr);
    }
    let Expr::BinaryExpr(binary) = expr else {
        return Err(unsupported(
            "a scalar subquery is only maintained in a comparison or a conjunction",
        ));
    };
    let operator = match binary.op {
        Operator::Eq => "=",
        Operator::NotEq => "<>",
        Operator::Lt => "<",
        Operator::LtEq => "<=",
        Operator::Gt => ">",
        Operator::GtEq => ">=",
        _ => {
            return Err(unsupported(
                "a scalar subquery comparison must be =, <>, <, <=, > or >=",
            ));
        }
    };
    // The passing set's direction as the scalar grows: `other > subq`
    // shrinks it, `subq > other` grows it; equality is not monotonic and
    // poisons the direction for the whole filter.
    let (decreasing, rendered, sql, aggregate, comparison, result) =
        match (binary.left.as_ref(), binary.right.as_ref()) {
            (Expr::ScalarSubquery(subquery), other)
                if !contains_scalar_subquery(other) =>
            {
                let (sql, aggregate, result) =
                    render_scalar_subquery(subquery, tables, scalars)?;
                let decreasing = match binary.op {
                    Operator::Gt | Operator::GtEq => Some(false),
                    Operator::Lt | Operator::LtEq => Some(true),
                    _ => None,
                };
                let comparison = plain_column_comparison(other, flip_operator(binary.op));
                (
                    decreasing,
                    format!("({sql}) {operator} {}", render_filter(other)?),
                    sql,
                    aggregate,
                    comparison,
                    result,
                )
            }
            (other, Expr::ScalarSubquery(subquery))
                if !contains_scalar_subquery(other) =>
            {
                let (sql, aggregate, result) =
                    render_scalar_subquery(subquery, tables, scalars)?;
                let decreasing = match binary.op {
                    Operator::Gt | Operator::GtEq => Some(true),
                    Operator::Lt | Operator::LtEq => Some(false),
                    _ => None,
                };
                let comparison = plain_column_comparison(other, binary.op);
                (
                    decreasing,
                    format!("{} {operator} ({sql})", render_filter(other)?),
                    sql,
                    aggregate,
                    comparison,
                    result,
                )
            }
            _ => {
                return Err(unsupported(
                    "a scalar subquery is only maintained standalone in a comparison",
                ));
            }
        };
    match decreasing {
        None => *direction_poisoned = true,
        Some(decreasing) => match scalar_values.iter_mut().find(|value| value.sql == sql)
        {
            Some(existing) if existing.decreasing != decreasing => {
                *direction_poisoned = true;
            }
            Some(existing) => {
                if existing.aggregate.is_none() {
                    existing.aggregate = aggregate;
                }
                if existing.comparison.is_none() {
                    existing.comparison = comparison;
                }
            }
            None => scalar_values.push(RowScalarValueSpec {
                sql,
                decreasing,
                aggregate,
                comparison,
                result,
            }),
        },
    }
    Ok(rendered)
}

/// Normalize a plain-column comparison to have the column expression on the
/// left.  The optimizer may coerce the column to the scalar's type with a
/// CAST, which is part of the rendered expression.
fn plain_column_comparison(
    expr: &Expr,
    operator: Operator,
) -> Option<RowScalarComparison> {
    let operator = match operator {
        Operator::Gt => ">",
        Operator::GtEq => ">=",
        Operator::Lt => "<",
        Operator::LtEq => "<=",
        _ => return None,
    };
    let mut columns = Vec::new();
    expr.apply(|node| {
        if let Expr::Column(column) = node
            && !columns.contains(&column.name)
        {
            columns.push(column.name.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .ok()?;
    if columns.is_empty() {
        return None;
    }
    Some(RowScalarComparison {
        expr: render_filter(expr).ok()?,
        columns,
        unchanged_columns: Vec::new(),
        operator: operator.to_string(),
    })
}

/// Reverse a comparison operator when moving the scalar subquery from the
/// left side to the right side (`scalar < col` is `col > scalar`).
fn flip_operator(operator: Operator) -> Operator {
    match operator {
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        other => other,
    }
}

/// Render one scalar subquery to self-contained SQL over its tables, which the
/// refresh registers under the names the SQL refers to.  When the subquery is
/// a decomposable global aggregate over one filtered table, its incremental
/// description is returned alongside the SQL.
fn render_scalar_subquery(
    subquery: &Subquery,
    tables: &HashMap<String, IvmTable>,
    scalars: &mut Vec<ScalarTableSpec>,
) -> Result<(String, Option<RowScalarAggregateSpec>, String)> {
    if !subquery.outer_ref_columns.is_empty() {
        return Err(unsupported("a correlated scalar subquery"));
    }
    let inner = peel(&subquery.subquery);
    let LogicalPlan::Aggregate(aggregate) = inner else {
        return Err(unsupported(format!(
            "a scalar subquery over {} (a global aggregate only)",
            plan_label(inner)
        )));
    };
    if !aggregate.group_expr.is_empty() {
        return Err(unsupported("a scalar subquery with GROUP BY"));
    }
    let mut scans = Vec::new();
    subquery
        .subquery
        .apply(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                scans.push(scan.table_name.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(|error| unsupported(format!("a scalar subquery {error}")))?;
    for name in scans {
        let source = resolve_table(tables, &name)?;
        if !scalars
            .iter()
            .any(|table| table.table_id == source.table_id)
        {
            scalars.push(ScalarTableSpec {
                name: name.to_string(),
                table_id: source.table_id.clone(),
            });
        }
    }
    let statement = datafusion::sql::unparser::plan_to_sql(&subquery.subquery)
        .map_err(|error| unsupported(format!("a scalar subquery {error}")))?;
    let result =
        encode_data_type(aggregate.schema.field(0).data_type()).unwrap_or_default();
    // Recognize the incremental aggregate shape without making analysis fail
    // for other scalar subqueries: unsupported shapes simply omit it and the
    // refresh keeps evaluating the SQL.
    let aggregate_spec = scalar_aggregate_spec(aggregate, tables).ok().flatten();
    Ok((statement.to_string(), aggregate_spec, result))
}

/// The incremental description of a scalar subquery's global aggregate, when
/// it is a single non-distinct `AVG`/`SUM` over one filtered table whose
/// result is a double or decimal (the filter comparison can then use the
/// maintained value rendered as a literal of that result type).
fn scalar_aggregate_spec(
    aggregate: &Aggregate,
    tables: &HashMap<String, IvmTable>,
) -> Result<Option<RowScalarAggregateSpec>> {
    if !aggregate.group_expr.is_empty() || aggregate.aggr_expr.len() != 1 {
        return Ok(None);
    }
    let result_type = aggregate.schema.field(0).data_type().clone();
    let supported_type = matches!(result_type, DataType::Float64)
        || matches!(result_type, DataType::Decimal128(_, _));
    if !supported_type {
        return Ok(None);
    }
    let Expr::AggregateFunction(function) = &aggregate.aggr_expr[0] else {
        return Ok(None);
    };
    let function_name = function.func.name().to_ascii_lowercase();
    if !matches!(function_name.as_str(), "avg" | "sum") {
        return Ok(None);
    }
    if function.params.distinct || function.params.filter.is_some() {
        return Ok(None);
    }
    if function.params.args.len() != 1 {
        return Ok(None);
    }
    if matches!(result_type, DataType::Decimal128(_, _)) && function_name != "avg" {
        return Ok(None);
    }
    let (source, filter) =
        collect_filtered_source(&aggregate.input, tables, "a scalar subquery")?;
    let Ok(argument) = render_expression(&function.params.args[0]) else {
        return Ok(None);
    };
    Ok(Some(RowScalarAggregateSpec {
        table_id: source.table_id.clone(),
        function: function_name,
        argument: Some(argument),
        filter,
        result: encode_data_type(&result_type)?,
    }))
}

/// The aggregate family: SUM/COUNT, MIN/MAX and COUNT(DISTINCT)/SUM(DISTINCT).
/// A projection of plain columns and the scalar aliases the optimizer hoists
/// above the scan: `CAST(column)` casts and shared aggregate `FILTER`
/// predicates.
pub(super) fn is_scalar_projection(projection: &Projection) -> bool {
    projection.expr.iter().all(|expr| match expr {
        Expr::Column(_) => true,
        Expr::Alias(alias) => match alias.expr.as_ref() {
            Expr::Cast(cast) => matches!(cast.expr.as_ref(), Expr::Column(_)),
            hoisted => validate_filter(hoisted).is_ok(),
        },
        _ => false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::test_helpers::*;

    #[tokio::test]
    async fn analyzes_row_expressions() {
        let analyzed = analyze(
            "select k, v * 2 as v2, case when v > 5 then 'big' else 'small' end as bucket from src",
        )
        .await
        .unwrap();
        let ViewSpec::Row {
            output_columns,
            output_exprs,
            filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a row spec");
        };
        assert_eq!(output_columns, vec!["k", "v2", "bucket"]);
        assert_eq!(output_exprs.len(), 3);
        let exprs = output_exprs
            .iter()
            .map(|expr| expr.replace(['(', ')'], ""))
            .collect::<Vec<_>>();
        assert_eq!(exprs[0], "k");
        assert_eq!(exprs[1], "v * 2");
        assert!(exprs[2].to_uppercase().starts_with("CASE"));
        assert_eq!(filter, None);

        // A plain projection stays compact; a rename keeps its expression.
        let analyzed = analyze("select k, v from src").await.unwrap();
        let ViewSpec::Row { output_exprs, .. } = analyzed.spec else {
            panic!("expected a row spec");
        };
        assert!(output_exprs.is_empty());

        let analyzed = analyze("select k, v as value from src").await.unwrap();
        let ViewSpec::Row {
            output_columns,
            output_exprs,
            ..
        } = analyzed.spec
        else {
            panic!("expected a row spec");
        };
        assert_eq!(output_columns, vec!["k", "value"]);
        assert_eq!(output_exprs, vec!["k", "v"]);

        // WHERE and expressions combine.
        let analyzed = analyze("select k, v + 1 as v1 from src where v > 5")
            .await
            .unwrap();
        let ViewSpec::Row {
            output_exprs,
            filter,
            ..
        } = analyzed.spec
        else {
            panic!("expected a row spec");
        };
        assert_eq!(output_exprs, vec!["k", "(v + 1)"]);
        assert_eq!(normalized(filter.as_deref()).as_deref(), Some("v > 5"));
    }

    #[tokio::test]
    async fn analyzes_scalar_subquery_filter() {
        let dim = source_table("dim");
        let analyzed = analyze_multi(
            "select k, v from src where v > (select avg(v) from dim)",
            vec![source_table("src"), dim.clone()],
        )
        .await
        .unwrap();
        let ViewSpec::Row { filter, scalar, .. } = analyzed.spec else {
            panic!("expected a row spec");
        };
        let raw = filter.as_deref().unwrap();
        assert!(raw.contains("avg("), "{raw}");
        assert!(raw.contains("dim"), "{raw}");
        let filter = normalized(filter.as_deref()).unwrap();
        assert!(filter.contains(" > "), "{filter}");
        let scalar = scalar.expect("scalar inputs");
        assert_eq!(scalar.tables.len(), 1);
        assert_eq!(scalar.tables[0].name, "dim");
        assert_eq!(scalar.tables[0].table_id, dim.table_id);

        // Two subqueries over the same table register it once.
        let analyzed = analyze_multi(
            "select k from src where v > (select avg(v) from dim) \
             and v < (select max(v) from dim)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::Row { scalar, .. } = analyzed.spec else {
            panic!("expected a row spec");
        };
        assert_eq!(scalar.expect("scalar inputs").tables.len(), 1);

        // The other comparison side, conjunctions and shared subqueries work.
        let analyzed = analyze_multi(
            "select k from src where (select max(v) from dim) < v and k > 1",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        let ViewSpec::Row { filter, scalar, .. } = analyzed.spec else {
            panic!("expected a row spec");
        };
        let filter = normalized(filter.as_deref()).unwrap();
        assert!(filter.contains(" < v"), "{filter}");
        assert!(filter.contains("k > 1"), "{filter}");
        assert_eq!(scalar.expect("scalar inputs").tables.len(), 1);

        // Rejections: GROUP BY, a non-aggregate subquery and a select-list
        // subquery.  A correlated one is a semi join against a per-key
        // aggregate (see analyzes_correlated_scalar_subquery).
        for sql in [
            "select k from src where v > (select avg(v) from dim group by k)",
            "select k from src where v > (select v from dim)",
            "select k, (select max(v) from dim) as m from src",
        ] {
            assert!(
                analyze_multi(sql, vec![source_table("src"), source_table("dim")])
                    .await
                    .is_err(),
                "{sql}"
            );
        }
        let correlated = analyze_multi(
            "select k from src s where v > (select avg(u.v) from dim u where u.k = s.k)",
            vec![source_table("src"), source_table("dim")],
        )
        .await
        .unwrap();
        assert!(matches!(correlated.spec, ViewSpec::SemiAnti { .. }));
    }
}
