// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// Where an output column of a fan-out statement comes from, traced down the
/// plan spine to the `Unnest` node.
#[derive(Debug, Clone, PartialEq)]
enum FanOutDef {
    /// A plain parent (source) column, under the name the projection below
    /// the `Unnest` exposes it as.
    Parent(String),
    /// One field of the unnested element struct.
    Element(String),
    /// The unnested struct column itself (feeds `get_field` above).
    StructCol,
}

/// Try to read the plan as a fan-out view: a projection over
/// `unnest(<list column or scalar-UDF call>)` over one keyed source, with
/// only projections, subquery aliases and parent-side filters between the
/// layers. Returns `None` for every other shape (the caller then applies the
/// blanket `UNNEST` refusal), and `Some(Err(..))` for shapes that are
/// recognizably fan-outs but cannot be maintained.
pub(super) fn try_analyze_fanout(
    plan: &LogicalPlan,
    tables: &HashMap<String, IvmTable>,
    request: &AnalyzeRequest,
) -> Option<Result<ViewSpec>> {
    // Walk the spine from the root to the (single) Unnest node.
    let mut above: Vec<&LogicalPlan> = Vec::new();
    let mut node = plan;
    let unnest = loop {
        match peel(node) {
            LogicalPlan::Unnest(unnest) => break unnest,
            LogicalPlan::Projection(projection) => {
                above.push(node);
                node = &projection.input;
            }
            LogicalPlan::SubqueryAlias(alias) => {
                above.push(node);
                node = &alias.input;
            }
            _ => return None,
        }
    };
    if unnest.list_type_columns.len() != 1 || !unnest.struct_type_columns.is_empty() {
        return None;
    }
    let (input_index, list) = &unnest.list_type_columns[0];
    let output_column = list.output_column.name.clone();
    let input_column = unnest
        .input
        .schema()
        .fields()
        .get(*input_index)
        .map(|field| field.name().clone());
    let input_column = input_column?;
    let field = unnest
        .schema
        .fields()
        .iter()
        .find(|field| field.name() == &output_column)?;
    let DataType::Struct(fields) = field.data_type() else {
        return None;
    };
    if fields.is_empty() {
        return None;
    }
    let element_fields = fields.clone();

    // Walk from the Unnest input down to the table scan, collecting the
    // parent filter and the definition of the unnest input column. Layers
    // are read back from the scan up so plain passthrough renames resolve
    // to source column names.
    let mut below: Vec<&LogicalPlan> = Vec::new();
    let mut node = &unnest.input;
    let scan = loop {
        match peel(node) {
            LogicalPlan::Projection(projection) => {
                below.push(node);
                node = &projection.input;
            }
            LogicalPlan::Filter(filter) => {
                below.push(node);
                node = &filter.input;
            }
            LogicalPlan::SubqueryAlias(alias) => {
                below.push(node);
                node = &alias.input;
            }
            LogicalPlan::Sort(sort) if sort.fetch.is_none() => {
                below.push(node);
                node = &sort.input;
            }
            LogicalPlan::TableScan(scan) => break scan,
            _ => return None,
        }
    };
    let source = match resolve_table(tables, &scan.table_name) {
        Ok(source) => source.clone(),
        Err(error) => return Some(Err(error)),
    };
    if source.primary_keys.is_empty() {
        return Some(Err(unsupported(format!(
            "a fan-out over {} needs a keyed source (append-only sources \
             are not supported)",
            source.table_name
        ))));
    }
    let mut filter = match scan_filter(&scan.filters) {
        Ok(filter) => filter,
        Err(error) => return Some(Err(error)),
    };
    // Bottom-up: `renames` maps each layer's output name to the source
    // column it passes through unchanged (absent when computed).
    let mut renames: HashMap<String, String> = scan
        .projected_schema
        .fields()
        .iter()
        .map(|field| (field.name().clone(), field.name().clone()))
        .collect();
    let mut unnest_source: Option<(Option<String>, String)> = None;
    for layer in below.iter().rev() {
        match peel(layer) {
            LogicalPlan::Projection(projection) => {
                let mut next: HashMap<String, String> = HashMap::new();
                for (expr, field) in
                    projection.expr.iter().zip(projection.schema.fields())
                {
                    let name = field.name().clone();
                    if name == input_column && unnest_source.is_none() {
                        match strip_alias(expr) {
                            Expr::ScalarFunction(function)
                                if function.args.len() == 1 =>
                            {
                                match strip_alias(&function.args[0]) {
                                    Expr::Column(column) => {
                                        unnest_source = Some((
                                            Some(function.func.name().to_string()),
                                            column.name.clone(),
                                        ));
                                    }
                                    _ => return None,
                                }
                            }
                            Expr::Column(column) => {
                                let source_name = renames.get(&column.name)?;
                                unnest_source = Some((None, source_name.clone()));
                            }
                            _ => return None,
                        }
                    }
                    if let Some(column) = column_name(strip_alias(expr))
                        && let Some(source_name) = renames.get(&column)
                    {
                        next.insert(name, source_name.clone());
                    }
                }
                renames = next;
            }
            LogicalPlan::Filter(filter_node) => {
                match render_filter(&filter_node.predicate) {
                    Ok(rendered) => {
                        filter = Some(combine_filter(filter, rendered));
                    }
                    Err(error) => return Some(Err(error)),
                }
            }
            _ => {}
        }
    }
    let (udf, source_column) = match unnest_source {
        Some(pair) => pair,
        // The unnest reads a scan column directly.
        None => (None, input_column.clone()),
    };
    if !source
        .schema
        .fields()
        .iter()
        .any(|f| f.name() == &source_column)
    {
        return None;
    }

    // Trace the outputs above the Unnest back to parent columns and element
    // fields.
    let mut defs: HashMap<String, FanOutDef> = unnest
        .schema
        .fields()
        .iter()
        .map(|field| {
            let def = if field.name() == &output_column {
                FanOutDef::StructCol
            } else {
                FanOutDef::Parent(field.name().clone())
            };
            (field.name().clone(), def)
        })
        .collect();
    for layer in above.iter().rev() {
        if let LogicalPlan::Projection(projection) = peel(layer) {
            let mut next: HashMap<String, FanOutDef> = HashMap::new();
            for (expr, field) in projection.expr.iter().zip(projection.schema.fields()) {
                let def = resolve_fanout_def(expr, &defs, &output_column)?;
                next.insert(field.name().clone(), def);
            }
            defs = next;
        }
    }
    let mut payload_columns: Vec<String> = Vec::new();
    let mut has_element = false;
    for field in plan.schema().fields() {
        match defs.get(field.name()) {
            Some(FanOutDef::Element(_)) => has_element = true,
            Some(FanOutDef::Parent(name)) => {
                let Some(source_name) = renames.get(name.as_str()) else {
                    // A computed parent-side column (not a plain passthrough
                    // of a source column) is not materialized by a fan-out.
                    return None;
                };
                if !source.primary_keys.contains(source_name)
                    && !payload_columns.contains(source_name)
                {
                    payload_columns.push(source_name.clone());
                }
            }
            _ => return None,
        }
    }
    if !has_element {
        return None;
    }
    let element_fields = match element_fields
        .iter()
        .map(|field| {
            Ok(FanOutFieldSpec {
                name: field.name().clone(),
                result: encode_data_type(field.data_type())?,
            })
        })
        .collect::<Result<Vec<_>>>()
    {
        Ok(fields) => fields,
        Err(error) => return Some(Err(error)),
    };
    Some(Ok(ViewSpec::FanOut {
        view_id: request.view_id.clone(),
        source_table_id: source.table_id.clone(),
        mv_table_id: request.mv_table_id.clone(),
        payload_columns,
        element_fields,
        udf,
        source_column,
        filter,
    }))
}

fn resolve_fanout_def(
    expr: &Expr,
    defs: &HashMap<String, FanOutDef>,
    output_column: &str,
) -> Option<FanOutDef> {
    match strip_alias(expr) {
        Expr::Column(column) => {
            if column.name == output_column {
                Some(FanOutDef::StructCol)
            } else {
                defs.get(&column.name).cloned()
            }
        }
        Expr::Placeholder(_) => Some(FanOutDef::StructCol),
        Expr::ScalarFunction(function) if function.func.name() == "get_field" => {
            let field_name = match (function.args.first(), function.args.get(1)) {
                (Some(base), Some(literal)) => {
                    let field_name = match strip_alias(literal) {
                        Expr::Literal(ScalarValue::Utf8(Some(name)), _) => name.clone(),
                        _ => return None,
                    };
                    match resolve_fanout_def(base, defs, output_column) {
                        Some(FanOutDef::StructCol) => field_name,
                        _ => return None,
                    }
                }
                _ => return None,
            };
            Some(FanOutDef::Element(field_name))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::test_helpers::{request, source_table};
    use arrow_schema::{Field, SchemaRef};
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};

    fn fan_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("arr", DataType::Utf8, true),
            Field::new("committed", DataType::Boolean, true),
            Field::new("ts", DataType::Int64, true),
        ]))
    }

    fn register_fan(ctx: &SessionContext) {
        let item = DataType::Struct(
            vec![
                Field::new("pos", DataType::Int64, true),
                Field::new("val", DataType::Utf8, true),
            ]
            .into(),
        );
        ctx.register_udf(create_udf(
            "fan",
            vec![DataType::Utf8],
            DataType::new_list(item, true),
            Volatility::Immutable,
            Arc::new(|_| Ok(ColumnarValue::Scalar(ScalarValue::Null))),
        ));
    }

    async fn analyze_fanout(sql: &str, table: IvmTable) -> Result<ViewSpec> {
        let ctx = SessionContext::new();
        register_fan(&ctx);
        let mem = datafusion::datasource::memory::MemTable::try_new(
            table.schema.clone(),
            vec![vec![]],
        )
        .unwrap();
        ctx.register_table("src", Arc::new(mem)).unwrap();
        let tables = HashMap::from([("src".to_string(), table)]);
        let plan = ctx.sql(sql).await.unwrap().logical_plan().clone();
        let optimized = ctx.state().optimize(&plan).unwrap();
        Ok(analyze_select(&optimized, &tables, &request())?.spec)
    }

    fn fan_table() -> IvmTable {
        let mut table = source_table("src");
        table.schema = fan_schema();
        table.primary_keys = vec!["k".to_string()];
        table
    }

    #[tokio::test]
    async fn analyzes_fanout_udf_with_parent_filter_and_payload() {
        let spec = analyze_fanout(
            "SELECT k, ts, u.pos AS p, u.val AS v \
             FROM (SELECT *, unnest(fan(arr)) AS u FROM src WHERE committed) t",
            fan_table(),
        )
        .await
        .unwrap();
        let ViewSpec::FanOut {
            payload_columns,
            element_fields,
            udf,
            source_column,
            filter,
            ..
        } = spec
        else {
            panic!("expected a fan-out spec");
        };
        assert_eq!(udf.as_deref(), Some("fan"));
        assert_eq!(source_column, "arr");
        assert_eq!(payload_columns, ["ts"]);
        assert_eq!(
            element_fields
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            ["pos", "val"]
        );
        let filter = filter.expect("parent filter");
        assert!(filter.contains("committed"), "{filter}");
    }

    #[tokio::test]
    async fn analyzes_fanout_over_a_list_column() {
        let mut table = fan_table();
        let mut fields: Vec<Field> = fan_schema()
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
            .collect();
        fields[1] = Field::new(
            "arr",
            DataType::new_list(
                DataType::Struct(
                    vec![
                        Field::new("pos", DataType::Int64, true),
                        Field::new("val", DataType::Utf8, true),
                    ]
                    .into(),
                ),
                true,
            ),
            true,
        );
        table.schema = Arc::new(Schema::new(fields));
        let spec = analyze_fanout(
            "SELECT k, u.pos, u.val FROM (SELECT *, unnest(arr) AS u FROM src) t",
            table,
        )
        .await
        .unwrap();
        let ViewSpec::FanOut {
            udf, source_column, ..
        } = spec
        else {
            panic!("expected a fan-out spec");
        };
        assert_eq!(udf, None);
        assert_eq!(source_column, "arr");
    }

    #[tokio::test]
    async fn rejects_unnest_shapes_outside_the_fanout_spine() {
        // Two unnests under a join are not a fan-out.
        let error = analyze_fanout(
            "SELECT a.k, a.u.pos FROM (SELECT *, unnest(fan(arr)) AS u FROM src) a \
             JOIN (SELECT *, unnest(fan(arr)) AS u FROM src) b ON a.k = b.k",
            fan_table(),
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("not maintained incrementally"),
            "{error}"
        );

        // A filter over element fields sits above the Unnest: not maintained.
        let error = analyze_fanout(
            "SELECT k, u.pos AS p FROM (SELECT *, unnest(fan(arr)) AS u FROM src) t \
             WHERE t.u.pos > 0",
            fan_table(),
        )
        .await
        .unwrap_err();
        assert!(
            error.to_string().contains("not maintained incrementally"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn fanout_over_an_unkeyed_source_is_unsupported() {
        let mut table = fan_table();
        table.primary_keys.clear();
        let error = analyze_fanout(
            "SELECT k, u.pos FROM (SELECT *, unnest(fan(arr)) AS u FROM src) t",
            table,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("keyed"), "{error}");
    }
}
