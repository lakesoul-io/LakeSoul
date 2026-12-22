// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The row projection view.

use super::*;

/// One table an uncorrelated scalar subquery reads.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScalarTableSpec {
    /// The name the rendered subquery refers to.
    pub name: String,
    /// The source table id.
    pub table_id: String,
}

/// The scalar subquery inputs of a row view's filter.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RowScalarSpec {
    /// Every table the subqueries read, deduplicated by table id.
    pub tables: Vec<ScalarTableSpec>,
    /// The scalar subqueries whose value the filter compares against, with
    /// the direction the passing set moves as the value grows, when every
    /// comparison is provably monotonic.  Empty when any comparison is not
    /// (equality, mixed directions): the refresh then always re-evaluates
    /// every row on a scalar change.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<RowScalarValueSpec>,
}

/// One scalar subquery of a row filter whose monotonic direction is known.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RowScalarValueSpec {
    /// The rendered subquery statement (`SELECT avg(...) FROM ...`).
    pub sql: String,
    /// True when the passing set shrinks as the scalar value grows
    /// (`col > (subquery)`), false when it grows (`col < (subquery)`).
    pub decreasing: bool,
    /// The decomposable global aggregate behind the subquery, when the
    /// analyzer recognized one (`AVG`/`SUM`/`COUNT` over one filtered table).
    /// An incremental refresh maintains its accumulator from the table's
    /// delta instead of re-evaluating the subquery over the full table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregate: Option<RowScalarAggregateSpec>,
    /// The plain-column comparison against this scalar, normalized with the
    /// column on the left.  Lets a restricted shrinking refresh select only
    /// the MV rows that can fail the new bound.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comparison: Option<RowScalarComparison>,
    /// The encoded result type of the scalar subquery, so a bound value can be
    /// bound as a typed literal of the same SQL type.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub result: String,
}

/// A plain-column comparison expression `expr operator (scalar subquery)`,
/// normalized with the column expression on the left.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowScalarComparison {
    /// The rendered left-hand expression over unqualified source columns.
    pub expr: String,
    /// Every source column the expression reads, so a restricted refresh can
    /// check the MV materializes them.
    pub columns: Vec<String>,
    /// The subset of [`Self::columns`] the view projects unchanged under the
    /// same name.  Only when every column is in this set may the bound be
    /// evaluated directly against MV rows.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unchanged_columns: Vec<String>,
    /// The comparison operator with the column expression on the left (`>`,
    /// `>=`, `<` or `<=`).
    pub operator: String,
}

/// The decomposable aggregate of a scalar filter subquery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowScalarAggregateSpec {
    /// The source table id the subquery aggregates.
    pub table_id: String,
    /// The aggregate function name (`avg` or `sum`).
    pub function: String,
    /// The rendered argument expression over the source columns; `None` is
    /// `COUNT(*)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub argument: Option<String>,
    /// The rendered predicate the source rows must satisfy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// The encoded result type of the scalar subquery, so the maintained
    /// value can be rendered as a literal of the same SQL type.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub result: String,
}

/// The typed scalar subquery inputs of a [`RowView`]: the SQL name and table
/// of every table the subqueries read.
#[derive(Debug, Clone)]
pub struct RowScalarView {
    /// `(SQL name, table)` of every subquery table.
    pub tables: Vec<(String, IvmTable)>,
    /// The monotonic scalar subqueries of the filter (see
    /// [`RowScalarSpec::values`]); empty disables the direction shortcut.
    pub values: Vec<RowScalarValueSpec>,
}

/// How a scalar-filter change is re-evaluated by a keyed row refresh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowScalarMode {
    /// Re-evaluate every current source row (the conservative path).
    Full,
    /// The scalar values did not move: only delta rows are re-evaluated.
    DeltaOnly,
    /// The values only moved in the direction that shrinks the passing
    /// set: re-evaluate the delta rows plus the rows the MV holds.
    Restricted,
}

/// The additive accumulator of one decomposable scalar subquery.
#[derive(Debug, Clone, Copy)]
struct RowScalarAccumulator {
    sum: f64,
    count: i64,
    /// The epoch whose window last updated this accumulator; replaying that
    /// epoch must not apply the signed delta a second time.
    epoch: i64,
}

/// The result of one incremental scalar-value update.
struct RowScalarUpdate {
    old_values: Vec<ScalarValue>,
    values: Vec<ScalarValue>,
    accumulators: Vec<Option<RowScalarAccumulator>>,
}

fn classify_row_scalar_values(
    specs: &[RowScalarValueSpec],
    old_values: Option<&[ScalarValue]>,
    new_values: &[ScalarValue],
) -> RowScalarMode {
    let Some(old_values) = old_values else {
        return RowScalarMode::Full;
    };
    if old_values.len() != new_values.len() || specs.len() != new_values.len() {
        return RowScalarMode::Full;
    }
    let mut changed = false;
    let mut shrinking = true;
    for ((old, new), spec) in old_values.iter().zip(new_values).zip(specs) {
        if old.is_null() && new.is_null() {
            continue;
        }
        if old.is_null() || new.is_null() {
            // SQL unknown comparison: stay conservative.
            return RowScalarMode::Full;
        }
        let Some(order) = new.partial_cmp(old) else {
            return RowScalarMode::Full;
        };
        if order != std::cmp::Ordering::Equal {
            changed = true;
        }
        let monotonic = if spec.decreasing {
            order != std::cmp::Ordering::Less
        } else {
            order != std::cmp::Ordering::Greater
        };
        if !monotonic {
            shrinking = false;
        }
    }
    if !changed {
        RowScalarMode::DeltaOnly
    } else if shrinking {
        RowScalarMode::Restricted
    } else {
        RowScalarMode::Full
    }
}

/// The SQL value of a decomposable scalar aggregate from its additive
/// accumulator.  SQL `SUM`/`AVG` over zero non-NULL inputs are NULL.
fn finalize_row_scalar_value(
    function: &str,
    sum: f64,
    count: i64,
) -> Result<Option<f64>> {
    match function {
        "sum" => Ok((count > 0).then_some(sum)),
        "avg" => Ok((count > 0).then_some(sum / count as f64)),
        other => Err(report!("unsupported scalar aggregate {other}")),
    }
}

/// Convert a finalized accumulator value to the scalar subquery's SQL type,
/// preserving NULL as a typed NULL scalar.
fn row_scalar_value_from_f64(
    spec: &RowScalarValueSpec,
    value: Option<f64>,
) -> Result<ScalarValue> {
    let data_type = if spec.result.is_empty() {
        DataType::Float64
    } else {
        decode_data_type(&spec.result)
            .map_err(|error| report!("invalid scalar result type: {error}"))?
    };
    let Some(value) = value else {
        return ScalarValue::try_from(&data_type)
            .map_err(|error| report!("cannot build scalar NULL: {error}"));
    };
    if !value.is_finite() {
        return Err(report!("non-finite scalar aggregate value"));
    }
    let scalar = match data_type {
        DataType::Float64 => ScalarValue::Float64(Some(value)),
        DataType::Float32 => ScalarValue::Float32(Some(value as f32)),
        DataType::Int64 => ScalarValue::Int64(Some(value as i64)),
        DataType::Decimal128(precision, scale) => ScalarValue::Float64(Some(value))
            .cast_to(&DataType::Decimal128(precision, scale))
            .map_err(|error| report!("cannot cast scalar value: {error}"))?,
        other => ScalarValue::Float64(Some(value))
            .cast_to(&other)
            .map_err(|error| report!("cannot cast scalar value: {error}"))?,
    };
    Ok(scalar)
}

/// A projection (and optional filter) of one source.
///
/// A keyed source is maintained with `delete(old) + insert(current)` per
/// changed primary key; an append-only source simply appends the rows that
/// pass the filter.  A filter may contain uncorrelated scalar subqueries over
/// other tables, which the refresh watches alongside the source.
#[derive(Debug, Clone)]
pub struct RowView {
    /// The view id.
    pub view_id: String,
    /// The source table (keyed or append-only).
    pub source: IvmTable,
    /// The materialized view table: the projected columns plus the row kind
    /// and the epoch.
    pub mv: IvmTable,
    /// The projected source columns; empty means all of them.
    pub output_columns: Vec<String>,
    /// The rendered projection expressions, parallel to
    /// [`Self::output_columns`]; empty means every column is projected
    /// unchanged.
    pub output_exprs: Vec<String>,
    /// An optional filter the source rows must satisfy.
    pub filter: Option<String>,
    /// The scalar subqueries of the filter, when it has any.  Their tables
    /// are registered (and watched) in addition to the source.
    pub scalar: Option<RowScalarView>,
}

impl RowView {
    /// A view that mirrors the source (all columns, no filter).
    pub fn new(view_id: impl Into<String>, source: IvmTable, mv: IvmTable) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            output_columns: Vec::new(),
            output_exprs: Vec::new(),
            filter: None,
            scalar: None,
        }
    }

    /// Project only `output_columns` (keyed sources must include their keys).
    pub fn with_output_columns(mut self, output_columns: Vec<String>) -> Self {
        self.output_columns = output_columns;
        self
    }

    /// The rendered projection expressions, parallel to the output columns
    /// (`v * 2` for a `v * 2 AS v2` projection).
    pub fn with_output_exprs(mut self, output_exprs: Vec<String>) -> Self {
        self.output_exprs = output_exprs;
        self
    }

    /// Only rows matching `filter` are materialized.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// The scalar subquery inputs of the filter (a keyed source only).
    pub fn with_scalar(mut self, scalar: RowScalarView) -> Self {
        self.scalar = Some(scalar);
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::Row {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            output_columns: self.output_columns.clone(),
            output_exprs: self.output_exprs.clone(),
            filter: self.filter.clone(),
            scalar: self.scalar.as_ref().map(|scalar| RowScalarSpec {
                tables: scalar
                    .tables
                    .iter()
                    .map(|(name, table)| ScalarTableSpec {
                        name: name.clone(),
                        table_id: table.table_id.clone(),
                    })
                    .collect(),
                values: scalar.values.clone(),
            }),
        }
    }
}

/// The schema of a [`RowView`] materialized view: the projected source
/// columns plus the row kind and the epoch.
pub fn row_mv_schema_for(
    source_schema: &Schema,
    output_columns: &[String],
) -> Result<SchemaRef> {
    row_expr_mv_schema_for(source_schema, output_columns, &[])
}

/// The schema of a [`RowView`] materialized view, with one rendered
/// projection expression per output column.  The expression types are derived
/// by planning each expression against the source schema.
pub fn row_expr_mv_schema_for(
    source_schema: &Schema,
    output_columns: &[String],
    output_exprs: &[String],
) -> Result<SchemaRef> {
    let mut columns = if output_columns.is_empty() {
        source_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>()
    } else {
        output_columns.to_vec()
    };
    let mut exprs = output_exprs.to_vec();
    // The MV schema appends the bookkeeping columns itself; a projection that
    // saw them through `SELECT *` must not materialize them twice.
    if columns.iter().any(|column| {
        column.eq_ignore_ascii_case(IVM_ROW_KINDS_COLUMN)
            || column.eq_ignore_ascii_case(IVM_EPOCH_COLUMN)
    }) {
        let mut kept_columns = Vec::with_capacity(columns.len());
        let mut kept_exprs = Vec::with_capacity(exprs.len());
        for (index, column) in columns.iter().enumerate() {
            if column.eq_ignore_ascii_case(IVM_ROW_KINDS_COLUMN)
                || column.eq_ignore_ascii_case(IVM_EPOCH_COLUMN)
            {
                continue;
            }
            kept_columns.push(column.clone());
            if !exprs.is_empty() {
                kept_exprs.push(exprs[index].clone());
            }
        }
        columns = kept_columns;
        exprs = kept_exprs;
    }
    let mut fields = if exprs.is_empty() {
        project_schema(source_schema, &columns)?
            .fields()
            .iter()
            .cloned()
            .collect::<Vec<_>>()
    } else {
        if exprs.len() != columns.len() {
            return Err(report!(
                "the projection needs one expression per output column"
            ));
        }
        let mut fields = Vec::with_capacity(columns.len());
        for (column, expression) in columns.iter().zip(&exprs) {
            let (data_type, nullable) = key_expression_type(source_schema, expression)?;
            fields.push(Arc::new(Field::new(column, data_type, nullable)));
        }
        fields
    };
    fields.push(Arc::new(Field::new(
        IVM_ROW_KINDS_COLUMN,
        DataType::Utf8,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// The source columns a [`RowView`] materializes.
/// The aliased projection expressions of a row view, parsed against the
/// source schema.
/// The MV range partitions an affected source row can live in.
///
/// Sound when every MV partition column is a plain source column the view
/// materializes unchanged, the source primary keys carry its partition columns
/// (a key cannot move between partitions), and the MV keys carry the partition
/// columns.  Every row the window can change then lies in one of the delta's
/// partitions, so the other MV partitions can be skipped.
fn row_mv_partitions(
    view: &RowView,
    window: &SourceWindow,
) -> Option<Vec<(String, Vec<String>)>> {
    let mv_partitions = &view.mv.range_partition_columns;
    if mv_partitions.is_empty() {
        return None;
    }
    let source = &view.source;
    if !source
        .range_partition_columns
        .iter()
        .all(|column| source.primary_keys.contains(column))
    {
        return None;
    }
    let outputs = row_output_columns(view);
    for partition in mv_partitions {
        if !source.range_partition_columns.contains(partition)
            || !view.mv.primary_keys.contains(partition)
        {
            return None;
        }
        let index = outputs.iter().position(|column| column == partition)?;
        // A computed projection would not carry the source's partition value.
        if let Some(expression) = view.output_exprs.get(index)
            && expression.trim() != partition
        {
            return None;
        }
    }
    let mut restriction = mv_partitions
        .iter()
        .map(|column| (column.clone(), Vec::new()))
        .collect::<Vec<_>>();
    for files in &window.added_files {
        let values = crate::table::parse_partition_values(
            &files.partition_desc,
            &source.range_partition_columns,
        )?;
        for (column, allowed) in restriction.iter_mut() {
            let index = source
                .range_partition_columns
                .iter()
                .position(|candidate| candidate == column)?;
            let value = values.get(index)?.clone();
            if !allowed.contains(&value) {
                allowed.push(value);
            }
        }
    }
    restriction
        .iter()
        .all(|(_, allowed)| !allowed.is_empty())
        .then_some(restriction)
}

fn row_projection(view: &RowView, context: &SessionContext) -> Result<Vec<Expr>> {
    let columns = row_output_columns(view);
    let mut seen = std::collections::HashSet::new();
    for column in &columns {
        if !seen.insert(column.clone()) {
            return Err(report!(
                "row view {}: duplicate output column {column} over source {}; columns={:?} exprs={:?}",
                view.view_id,
                view.source.table_name,
                columns,
                view.output_exprs
            ));
        }
    }
    if view.output_exprs.is_empty() {
        return Ok(columns.iter().map(|column| col(column.as_str())).collect());
    }
    columns
        .iter()
        .zip(&view.output_exprs)
        .map(|(column, expression)| {
            let expression = parse_row_expression(
                context,
                &view.source.schema,
                expression,
            )
            .map_err(|error| {
                report!(
                    "row view {}: invalid projection expression {expression:?}: {error}",
                    view.view_id
                )
            })?;
            Ok(expression.alias(column))
        })
        .collect()
}

/// Parse a rendered projection expression.  A plan may keep an internal
/// column in lower case (`rowkinds`), while the table schema preserves its
/// spelling (`rowKinds`); retry against a lower-cased schema and restore the
/// real field names.
fn parse_row_expression(
    context: &SessionContext,
    schema: &Schema,
    expression: &str,
) -> Result<Expr> {
    let df_schema = DFSchema::try_from(schema.clone())
        .map_err(|error| report!("invalid source schema: {error}"))?;
    if let Ok(expr) = context.state().create_logical_expr(expression, &df_schema) {
        return Ok(expr);
    }
    let lowered = Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| {
                Field::new(
                    field.name().to_lowercase(),
                    field.data_type().clone(),
                    field.is_nullable(),
                )
            })
            .collect::<Vec<_>>(),
    );
    let lowered_schema = DFSchema::try_from(lowered)
        .map_err(|error| report!("invalid source schema: {error}"))?;
    let expr = context
        .state()
        .create_logical_expr(expression, &lowered_schema)
        .map_err(|error| report!("{error}"))?;
    expr.transform_down(|node| {
        if let Expr::Column(column) = &node
            && schema.field_with_name(&column.name).is_err()
            && let Some(field) = schema
                .fields()
                .iter()
                .find(|field| field.name().eq_ignore_ascii_case(&column.name))
        {
            return Ok(Transformed::yes(Expr::Column(Column::new(
                column.relation.clone(),
                field.name().clone(),
            ))));
        }
        Ok(Transformed::no(node))
    })
    .map(|transformed| transformed.data)
    .map_err(|error| report!("{error}"))
}

fn row_output_columns(view: &RowView) -> Vec<String> {
    let resolve = |name: &str| {
        view.source
            .schema
            .field_with_name(name)
            .map(|field| field.name().clone())
            .or_else(|_| {
                view.source
                    .schema
                    .fields()
                    .iter()
                    .find(|field| field.name().eq_ignore_ascii_case(name))
                    .map(|field| field.name().clone())
                    .ok_or(())
            })
            .unwrap_or_else(|_| name.to_string())
    };
    let columns = if view.output_columns.is_empty() {
        view.source
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>()
    } else {
        view.output_columns.clone()
    };
    columns
        .into_iter()
        .filter(|column| {
            !column.eq_ignore_ascii_case(IVM_ROW_KINDS_COLUMN)
                && !column.eq_ignore_ascii_case(IVM_EPOCH_COLUMN)
        })
        .map(|column| resolve(&column))
        .collect()
}

/// Validate that a projection/filter view can be maintained.
async fn validate_row_view(view: &RowView) -> Result<()> {
    let columns = row_output_columns(view);
    if view.output_exprs.is_empty() {
        project_schema(&view.source.schema, &columns)?;
    } else {
        if view.output_exprs.len() != columns.len() {
            return Err(report!(
                "row view {}: the projection needs one expression per output column",
                view.view_id
            ));
        }
        let context = refresh_session();
        let df_schema = DFSchema::try_from(view.source.schema.as_ref().clone())
            .map_err(|error| report!("invalid source schema: {error}"))?;
        for expression in &view.output_exprs {
            context
                .state()
                .create_logical_expr(expression, &df_schema)
                .map_err(|error| {
                    report!(
                        "row view {}: invalid projection expression {expression:?}: {error}",
                        view.view_id
                    )
                })?;
        }
    }
    if !view.source.primary_keys.is_empty() {
        for key in &view.source.primary_keys {
            let field = view.source.schema.field_with_name(key).map_err(|_| {
                report!(
                    "row view {}: key column {key} is not in the source",
                    view.view_id
                )
            })?;
            if !columns.contains(key) {
                return Err(report!(
                    "row view {}: output columns must contain the source key {key}",
                    view.view_id
                ));
            }
            // A key must be projected unchanged, so the MV rows stay keyed by
            // the source key.
            if let Some(position) = columns.iter().position(|column| column == key)
                && let Some(expression) = view.output_exprs.get(position)
            {
                let context = refresh_session();
                let df_schema =
                    DFSchema::try_from(view.source.schema.as_ref().clone())
                        .map_err(|error| report!("invalid source schema: {error}"))?;
                let parsed = context
                    .state()
                    .create_logical_expr(expression, &df_schema)
                    .map_err(|error| {
                        report!(
                            "row view {}: invalid projection expression {expression:?}: {error}",
                            view.view_id
                        )
                    })?;
                // A cast to the key's own type is an identity the optimizer
                // introduces around a plain column; the value is unchanged.
                let unchanged = match &parsed {
                    Expr::Column(column) => column.name == *key,
                    Expr::Cast(cast) => {
                        cast.field.data_type() == field.data_type()
                            && matches!(
                                cast.expr.as_ref(),
                                Expr::Column(column) if column.name == *key
                            )
                    }
                    _ => false,
                };
                if !unchanged {
                    return Err(report!(
                        "row view {}: the key column {key} must be projected unchanged",
                        view.view_id
                    ));
                }
            }
        }
        // A composite key may have a nullable component (a window partition
        // column, say) as long as at least one component is non-null; the
        // source primary key in the same key list keeps rows distinct.
        if view.source.primary_keys.iter().all(|key| {
            view.source
                .schema
                .field_with_name(key)
                .is_ok_and(|field| field.is_nullable())
        }) {
            return Err(report!(
                "row view {}: source {} needs a non-null key column",
                view.view_id,
                view.source.table_name
            ));
        }
    }
    if view.filter.is_some() {
        // The parser resolves every referenced column against the source schema
        // and every subquery table against the registered ones.
        let context = scalar_context(view)?;
        row_filter_predicate(&context, view).await?;
    }
    if view.scalar.is_some() {
        if view.filter.is_none() {
            return Err(report!(
                "row view {}: scalar subqueries without a filter",
                view.view_id
            ));
        }
        // A scalar subquery is only re-evaluated for every key, which needs a
        // keyed source.
        if view.source.primary_keys.is_empty() {
            return Err(report!(
                "row view {}: a scalar subquery needs a keyed source",
                view.view_id
            ));
        }
    }
    Ok(())
}

/// A session with the view's scalar subquery tables registered as empty
/// relations (enough to parse and plan the filter).
fn scalar_context(view: &RowView) -> Result<SessionContext> {
    let context = refresh_session();
    if let Some(scalar) = &view.scalar {
        for (name, table) in &scalar.tables {
            let provider: Arc<dyn datafusion::catalog::TableProvider> =
                Arc::new(datafusion::datasource::memory::MemTable::try_new(
                    table.schema.clone(),
                    vec![vec![]],
                )?);
            super::register_relation(&context, name, provider)
                .map_err(|error| report!("row view {}: {error}", view.view_id))?;
        }
    }
    Ok(context)
}

impl IvmRuntime {
    /// Persist a projection/filter view spec (idempotent).
    pub async fn register_row_view(&self, view: &RowView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// A session with the row view's scalar subquery tables registered in
    /// their current state, so the filter's subqueries can resolve and run.
    async fn scalar_context_with_state(&self, view: &RowView) -> Result<SessionContext> {
        let context = refresh_session();
        let Some(scalar) = &view.scalar else {
            return Ok(context);
        };
        for (name, table) in &scalar.tables {
            let frame = filter_deletes(
                self.current_table_frame(&context, table)?,
                change_column(table),
            )?;
            super::register_relation(&context, name, frame.into_view())
                .map_err(|error| report!("row view {}: {error}", view.view_id))?;
        }
        Ok(context)
    }

    /// Refresh a projection/filter view.
    ///
    /// A keyed source is maintained per changed primary key (`delete(old) +
    /// insert(current)` when the row passes the filter); an append-only source
    /// simply appends the delta rows that pass.
    pub async fn refresh_row(&self, view: &RowView) -> Result<Option<i64>> {
        self.register_row_view(view).await?;
        validate_row_view(view).await?;

        let window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.source,
                view.filter.as_deref(),
            )
            .await?;
        // The scalar subquery inputs are watched as well: a change to one of
        // them can flip any row, so every known key is re-evaluated.
        let mut scalar_windows = Vec::new();
        if let Some(scalar) = &view.scalar {
            for (_, table) in &scalar.tables {
                scalar_windows
                    .push(self.collect_source_window(&view.view_id, table).await?);
            }
        }
        let scalar_changed = scalar_windows
            .iter()
            .any(|window| !window.added_files.is_empty());
        let outer_changed = !window.added_files.is_empty();
        if !outer_changed && !scalar_changed {
            return Ok(None);
        }
        let mut identity = window.identity.clone();
        for scalar_window in &scalar_windows {
            identity.extend(scalar_window.identity.iter().cloned());
        }
        let record = match self
            .begin_window(&view.view_id, &identity, &view.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                let mut cursors = window.cursors;
                for scalar_window in scalar_windows {
                    cursors.extend(scalar_window.cursors);
                }
                self.advance_cursors(&view.view_id, cursors).await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();
        let keyed = !view.source.primary_keys.is_empty();
        // A pending-epoch replay may already have written the new scalar
        // threshold into the state table; the persisted value is not the
        // pre-window threshold, so disable threshold-based pruning.
        let replaying =
            window.barrier || scalar_windows.iter().any(|window| window.barrier);

        let mut scalar_new_values = None;
        let mut scalar_new_accumulators = None;
        let mut predicate_values = None;
        let mut scalar_mode = RowScalarMode::DeltaOnly;
        if scalar_changed {
            if let Some(update) = self
                .update_row_scalar_values(view, &scalar_windows, epoch)
                .await?
            {
                scalar_mode = classify_row_scalar_values(
                    view.scalar
                        .as_ref()
                        .map(|scalar| scalar.values.as_slice())
                        .unwrap_or(&[]),
                    Some(&update.old_values),
                    &update.values,
                );
                predicate_values = Some(update.values.clone());
                scalar_new_values = Some(update.values);
                scalar_new_accumulators = Some(update.accumulators);
            }
        } else if let Some(scalar) = &view.scalar
            && !scalar.values.is_empty()
        {
            predicate_values = self.read_row_scalar_values(view).await?;
        }
        // Bind the persisted filter to typed literals in the parsed
        // expression when every scalar has a maintained value; otherwise
        // evaluate the original expression against the scalar tables.
        let literal_values = predicate_values.as_ref().filter(|values| {
            view.scalar.as_ref().is_some_and(|scalar| {
                !scalar.values.is_empty() && scalar.values.len() == values.len()
            })
        });
        let bound_predicate = if let Some(values) = literal_values {
            let parse_context = scalar_context(view)?;
            row_filter_predicate_with_values(&parse_context, view, values).await?
        } else {
            None
        };
        let (context, predicate) = if let Some(predicate) = bound_predicate {
            (refresh_session(), Some(predicate))
        } else if view.scalar.is_some() {
            let context = self.scalar_context_with_state(view).await?;
            let predicate = row_filter_predicate(&context, view).await?;
            (context, predicate)
        } else {
            let context = refresh_session();
            let predicate = row_filter_predicate(&context, view).await?;
            (context, predicate)
        };
        // Computed before the delta read moves `window.added_files`.
        let partitions = row_mv_partitions(view, &window);
        let delta = if outer_changed {
            self.groups_table_frame(&context, &view.source, window.added_files)?
        } else {
            dataframe(&context, Vec::new(), &view.source.schema)?
        };
        let output_exprs = row_projection(view, &context)?;

        if keyed {
            let key_names = view
                .source
                .primary_keys
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            let key_exprs = view
                .source
                .primary_keys
                .iter()
                .map(|column| col(column.as_str()))
                .collect::<Vec<_>>();
            // The delta is the merged current state of the changed keys.
            // The MV is read as a streaming provider (optionally restricted
            // to the touched range partitions); the semi-joins below select
            // the affected keys, so no key list is collected.
            if scalar_changed && scalar_new_values.is_none() {
                let (mode, values) = self.classify_row_scalar(view, &context).await?;
                scalar_mode = mode;
                scalar_new_values = values;
            }
            if replaying && scalar_changed {
                scalar_mode = RowScalarMode::Full;
            }
            let (source_now, mv, affected) = if scalar_mode == RowScalarMode::Full {
                let source_now = filter_deletes(
                    self.current_table_frame(&context, &view.source)?,
                    change_column(&view.source),
                )?;
                // A scalar subquery change re-evaluates every current source
                // key, plus the identities this window deleted.
                let affected = source_now
                    .clone()
                    .select(key_exprs.clone())?
                    .distinct()?
                    .union(delta.clone().select(key_exprs.clone())?.distinct()?)?
                    .distinct()?;
                // The view only holds rows whose source identity still
                // exists (or was removed by this window), so its old rows are
                // read through the same keyed lookup as a normal refresh.
                // Only a target keyed differently from its source needs the
                // full MV read.
                let (mv, affected) = if view.mv.primary_keys == view.source.primary_keys {
                    let mv = self
                        .lookup_source_by_join_keys_null_safe(
                            &context,
                            &view.mv,
                            affected.clone(),
                            &view.source.primary_keys,
                            &view.mv.primary_keys,
                            true,
                        )
                        .await?;
                    (mv, affected)
                } else {
                    let mv = match &partitions {
                        Some(restriction) => {
                            self.current_table_frame_filtered_partitions(
                                &context,
                                &view.mv,
                                Vec::new(),
                                restriction,
                            )
                            .await?
                        }
                        None => self.current_table_frame(&context, &view.mv)?,
                    };
                    // The fallback read has no key to probe, so every
                    // row it returns is a candidate for retraction.
                    let affected = affected
                        .union(mv.clone().select(key_exprs.clone())?.distinct()?)?
                        .distinct()?;
                    (mv, affected)
                };
                (source_now, mv, affected)
            } else if scalar_mode == RowScalarMode::Restricted {
                // The scalar values only moved in the direction that shrinks
                // the passing set: rows outside the MV that did not change
                // still fail.  When every bounded comparison is a plain MV
                // column predicate, select only the MV rows that fail the
                // new bound and re-evaluate those keys plus the delta keys
                // instead of every row the MV holds.
                let mv_now = self.current_table_frame(&context, &view.mv)?;
                let failure = row_scalar_failure_sql(view, predicate_values.as_deref());
                let delta_keys = delta.clone().select(key_exprs.clone())?.distinct()?;
                if let Some(failure) = failure {
                    // One scan of the MV yields the old rows of both the
                    // delta keys and the rows that fail the new bounds.
                    context
                        .register_table("__ivm_mv_scan", mv_now.into_view())
                        .map_err(|error| {
                            report!("cannot register row MV scan: {error}")
                        })?;
                    context
                        .register_table(
                            "__ivm_delta_keys",
                            delta_keys.clone().into_view(),
                        )
                        .map_err(|error| {
                            report!("cannot register row delta keys: {error}")
                        })?;
                    let key_condition = view
                        .source
                        .primary_keys
                        .iter()
                        .map(|key| {
                            format!("m.{} = d.{}", quote_ident(key), quote_ident(key))
                        })
                        .collect::<Vec<_>>()
                        .join(" AND ");
                    let sql = format!(
                        "SELECT m.* FROM __ivm_mv_scan m \
                         WHERE ({failure}) OR EXISTS ( \
                             SELECT 1 FROM __ivm_delta_keys d WHERE {key_condition})"
                    );
                    let mv = context.sql(&sql).await.map_err(|error| {
                        report!("row scalar restricted MV scan failed: {error}")
                    })?;
                    // The candidate rows feed several joins (already/inserts/
                    // deletes); materialize the single MV scan so it is not
                    // re-executed once per reference.
                    let batches = mv.collect().await?;
                    let mv = if batches.is_empty() {
                        dataframe(&context, Vec::new(), &view.mv.schema)?
                    } else {
                        context.read_batches(batches)?
                    };
                    let affected = delta_keys
                        .union(mv.clone().select(key_exprs.clone())?.distinct()?)?
                        .distinct()?;
                    // Failing keys already fail the new predicate, so their
                    // source rows cannot contribute passing rows; only the
                    // delta rows need re-evaluation.
                    let source_now =
                        filter_deletes(delta.clone(), change_column(&view.source))?;
                    (source_now, mv, affected)
                } else {
                    let mv_keys = mv_now.clone().select(key_exprs.clone())?.distinct()?;
                    let source_for_mv = self
                        .lookup_source_by_join_keys_null_safe(
                            &context,
                            &view.source,
                            mv_keys.clone(),
                            &view.source.primary_keys,
                            &view.source.primary_keys,
                            true,
                        )
                        .await?;
                    let delta_clean =
                        filter_deletes(delta.clone(), change_column(&view.source))?;
                    let source_now = delta_clean.union(source_for_mv)?.distinct()?;
                    let affected = delta_keys.union(mv_keys)?.distinct()?;
                    (source_now, mv_now, affected)
                }
            } else {
                // The changed keys include delete tombstones: their state row
                // must be retracted even though no new row survives.
                let affected = delta.clone().select(key_exprs.clone())?.distinct()?;
                let source_now = filter_deletes(delta, change_column(&view.source))?;
                let mv = if view.mv.primary_keys == view.source.primary_keys {
                    let mv = self
                        .lookup_source_by_join_keys_null_safe(
                            &context,
                            &view.mv,
                            affected.clone(),
                            &view.source.primary_keys,
                            &view.mv.primary_keys,
                            true,
                        )
                        .await?;
                    // The delta-key MV rows are reused by the already,
                    // insert and delete joins; materialize the bounded lookup
                    // once instead of repeating it per reference.
                    let batches = mv.collect().await?;
                    if batches.is_empty() {
                        dataframe(&context, Vec::new(), &view.mv.schema)?
                    } else {
                        context.read_batches(batches)?
                    }
                } else {
                    match &partitions {
                        Some(restriction) => {
                            self.current_table_frame_filtered_partitions(
                                &context,
                                &view.mv,
                                Vec::new(),
                                restriction,
                            )
                            .await?
                        }
                        None => self.current_table_frame(&context, &view.mv)?,
                    }
                };
                (source_now, mv, affected)
            };
            // Every delta row belongs to an affected key; a scalar change
            // re-evaluates every current source row.
            let mut passing = source_now;
            if let Some(predicate) = predicate {
                passing = passing.filter(predicate)?;
            }
            let already = mv
                .clone()
                .filter(col(IVM_EPOCH_COLUMN).eq(lit(epoch)))?
                .select(key_exprs.clone())?
                .distinct()?;
            // Rows whose full materialized form is unchanged stay in the MV
            // untouched: neither reinserted nor deleted.  Without this, a
            // scalar change rewrites every passing row (delete + insert)
            // even when the filter outcome is identical.
            let delete_exprs = row_output_columns(view)
                .iter()
                .map(|column| col(column.as_str()))
                .collect::<Vec<_>>();
            let mut compare_names: Vec<String> =
                key_names.iter().map(|name| name.to_string()).collect();
            for column in row_output_columns(view) {
                if !compare_names.contains(&column) {
                    compare_names.push(column);
                }
            }
            let compare_refs: Vec<&str> =
                compare_names.iter().map(String::as_str).collect();
            let passing_values = passing.select(output_exprs.clone())?;
            let inserts = passing_values
                .clone()
                .join(already, JoinType::LeftAnti, &key_names, &key_names, None)?
                .join(
                    mv.clone(),
                    JoinType::LeftAnti,
                    &compare_refs,
                    &compare_refs,
                    None,
                )?
                .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
            // The deleted rows come from the MV, so they are selected by
            // their materialized names rather than by the source expressions.
            let deletes = mv
                .join(affected, JoinType::LeftSemi, &key_names, &key_names, None)?
                .filter(col(IVM_EPOCH_COLUMN).not_eq(lit(epoch)))?
                .join(
                    passing_values,
                    JoinType::LeftAnti,
                    &compare_refs,
                    &compare_refs,
                    None,
                )?
                .select(delete_exprs)?
                .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
                .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
            let mut sort_exprs = view
                .source
                .primary_keys
                .iter()
                .map(|key| column_expr(key))
                .collect::<Vec<_>>();
            sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
            // State writes come before the target write so staging the target
            // means the complete set of state and target writes is journaled.
            if let Some(accumulators) = &scalar_new_accumulators {
                commit_ids.extend(
                    self.persist_row_scalar_accumulators(view, accumulators, epoch)
                        .await?,
                );
            }
            if let Some(values) = &scalar_new_values {
                commit_ids
                    .extend(self.persist_row_scalar_values(view, values, epoch).await?);
            }
            commit_ids.extend(
                append_dataframe(
                    &view.mv,
                    &self.client,
                    collapse_update_deletes(
                        &self.metadata,
                        &context,
                        &view.mv,
                        inserts,
                        deletes,
                    )
                    .await?
                    .sort_by(sort_exprs)?,
                )
                .await?
                .commit_ids,
            );
        } else {
            // A CDC tombstone (`delete`) is not a row: an
            // append-only source cannot retract the matching insert, but the
            // marker itself must not become a live row.
            let mut rows = filter_deletes(delta, change_column(&view.source))?;
            if let Some(predicate) = predicate {
                rows = rows.filter(predicate)?;
            }
            commit_ids.extend(
                append_dataframe(
                    &view.mv,
                    &self.client,
                    rows.select(output_exprs)?
                        .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
                )
                .await?
                .commit_ids,
            );
        }

        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        let mut cursors = window.cursors;
        for scalar_window in scalar_windows {
            cursors.extend(scalar_window.cursors);
        }
        self.advance_cursors(&view.view_id, cursors).await?;
        Ok(Some(epoch))
    }

    /// Update one decomposable scalar subquery's accumulator from a source
    /// window: the changed keys' old rows are subtracted and their new rows
    /// added, filtered by the subquery's own predicate.
    async fn scalar_delta_contribution(
        &self,
        table: &IvmTable,
        window: &SourceWindow,
        spec: &RowScalarAggregateSpec,
    ) -> Result<(f64, i64)> {
        if window.added_files.is_empty() {
            return Ok((0.0, 0));
        }
        let Some(argument) = spec.argument.as_deref() else {
            return Err(report!(
                "scalar aggregate {} has no argument",
                spec.function
            ));
        };
        let context = refresh_session();
        let delta = super::signed_source_delta(
            self,
            &context,
            table,
            window,
            spec.filter.as_deref(),
        )
        .await?;
        let weight = quote_ident(&delta.weight_column);
        context
            .register_table("__ivm_scalar_delta", delta.frame.into_view())
            .map_err(|error| report!("cannot register scalar delta: {error}"))?;
        let sql = format!(
            "SELECT CAST(COALESCE(SUM(CASE WHEN {weight} > 0 THEN CAST(({argument}) AS DOUBLE) ELSE NULL END), 0.0) \
                       - COALESCE(SUM(CASE WHEN {weight} < 0 THEN CAST(({argument}) AS DOUBLE) ELSE NULL END), 0.0) AS DOUBLE) AS d_sum, \
                    CAST(COALESCE(SUM(CASE WHEN {weight} > 0 AND ({argument}) IS NOT NULL THEN 1 ELSE 0 END), 0) \
                       - COALESCE(SUM(CASE WHEN {weight} < 0 AND ({argument}) IS NOT NULL THEN 1 ELSE 0 END), 0) AS BIGINT) AS d_count \
             FROM __ivm_scalar_delta"
        );
        let batches = context
            .sql(&sql)
            .await
            .map_err(|error| report!("scalar delta aggregate failed: {error}"))?
            .collect()
            .await?;
        for batch in &batches {
            if batch.num_rows() == 0 {
                continue;
            }
            let sum = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .ok_or_else(|| report!("scalar delta sum is not double"))?;
            let count = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .ok_or_else(|| report!("scalar delta count is not bigint"))?;
            return Ok((
                if sum.is_null(0) { 0.0 } else { sum.value(0) },
                if count.is_null(0) { 0 } else { count.value(0) },
            ));
        }
        Ok((0.0, 0))
    }

    /// Incrementally update every scalar value of a row view from the scalar
    /// input windows.  Returns `None` when any subquery is not decomposable
    /// or its accumulator state is missing, so the caller falls back to the
    /// full scalar evaluation.
    async fn update_row_scalar_values(
        &self,
        view: &RowView,
        scalar_windows: &[SourceWindow],
        epoch: i64,
    ) -> Result<Option<RowScalarUpdate>> {
        let Some(scalar) = &view.scalar else {
            return Ok(None);
        };
        if scalar.values.is_empty() || view.mv.primary_keys != view.source.primary_keys {
            return Ok(None);
        }
        let Some(old_values) = self.read_row_scalar_values(view).await? else {
            return Ok(None);
        };
        if old_values.len() != scalar.values.len() {
            return Ok(None);
        }
        let mut accumulators = self.read_row_scalar_accumulators(view).await?;
        let mut values = Vec::with_capacity(scalar.values.len());
        let mut new_accumulators = Vec::with_capacity(scalar.values.len());
        for (index, spec) in scalar.values.iter().enumerate() {
            let Some(aggregate) = &spec.aggregate else {
                return Ok(None);
            };
            let Some((table_index, (_, table))) = scalar
                .tables
                .iter()
                .enumerate()
                .find(|(_, (_, table))| table.table_id == aggregate.table_id)
            else {
                return Ok(None);
            };
            let Some(window) = scalar_windows.get(table_index) else {
                return Ok(None);
            };
            let Some(accumulator) = accumulators.remove(&index) else {
                return Ok(None);
            };
            // A replayed window whose additive accumulator write already
            // landed must not add the signed delta again.
            let already_applied = accumulator.epoch >= epoch;
            let (delta_sum, delta_count) = if already_applied {
                (0.0, 0)
            } else {
                self.scalar_delta_contribution(table, window, aggregate)
                    .await?
            };
            let mut sum = accumulator.sum + delta_sum;
            let count = accumulator.count + delta_count;
            if count < 0 {
                return Ok(None);
            }
            if count == 0 {
                sum = 0.0;
            } else if !sum.is_finite() {
                return Ok(None);
            }
            let value = finalize_row_scalar_value(&aggregate.function, sum, count)?;
            if let Some(value) = value
                && !value.is_finite()
            {
                return Ok(None);
            }
            values.push(row_scalar_value_from_f64(spec, value)?);
            new_accumulators.push(Some(RowScalarAccumulator {
                sum,
                count,
                epoch: accumulator.epoch.max(epoch),
            }));
        }
        Ok(Some(RowScalarUpdate {
            old_values,
            values,
            accumulators: new_accumulators,
        }))
    }

    /// Classify a scalar-filter change by comparing the subquery values
    /// against the previous refresh's persisted values: unchanged values
    /// keep the delta-only path, values that only moved in the direction
    /// that shrinks the passing set allow the restricted re-evaluation,
    /// anything else re-evaluates every row.  Returns the mode and the new
    /// values (to persist after a successful refresh).
    async fn classify_row_scalar(
        &self,
        view: &RowView,
        context: &SessionContext,
    ) -> Result<(RowScalarMode, Option<Vec<ScalarValue>>)> {
        let Some(scalar) = &view.scalar else {
            return Ok((RowScalarMode::Full, None));
        };
        if scalar.values.is_empty() || view.mv.primary_keys != view.source.primary_keys {
            return Ok((RowScalarMode::Full, None));
        }
        let mut new_values = Vec::with_capacity(scalar.values.len());
        for value in &scalar.values {
            let frame = match context.sql(&format!("SELECT ({}) AS v", value.sql)).await {
                Ok(frame) => frame,
                Err(_) => return Ok((RowScalarMode::Full, None)),
            };
            let batches = match frame.collect().await {
                Ok(batches) => batches,
                Err(_) => return Ok((RowScalarMode::Full, None)),
            };
            let Some(batch) = batches.iter().find(|batch| batch.num_rows() > 0) else {
                return Ok((RowScalarMode::Full, None));
            };
            let Ok(scalar) = ScalarValue::try_from_array(batch.column(0), 0) else {
                return Ok((RowScalarMode::Full, None));
            };
            new_values.push(scalar);
        }
        let old_values = self.read_row_scalar_values(view).await?;
        let mode = classify_row_scalar_values(
            &scalar.values,
            old_values.as_deref(),
            &new_values,
        );
        Ok((mode, Some(new_values)))
    }

    /// The persisted previous scalar values of a row view, aligned with
    /// `scalar.values` by index, when a state table exists with a value for
    /// every subquery.
    async fn read_row_scalar_values(
        &self,
        view: &RowView,
    ) -> Result<Option<Vec<ScalarValue>>> {
        let Some(state) = self.open_row_scalar_state(view, false).await? else {
            return Ok(None);
        };
        let context = refresh_session();
        context
            .register_table("scalar_state", Arc::new(self.table_provider(&state)))
            .map_err(|error| report!("cannot register scalar state: {error}"))?;
        let batches = context
            .sql("SELECT name, value FROM scalar_state")
            .await
            .map_err(|error| report!("cannot read scalar state: {error}"))?
            .collect()
            .await?;
        let mut by_name: std::collections::HashMap<String, Option<String>> =
            std::collections::HashMap::new();
        for batch in &batches {
            let names = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>();
            let (Some(names), Some(values)) = (names, values) else {
                continue;
            };
            for row in 0..batch.num_rows() {
                let parsed = if values.is_null(row) {
                    None
                } else {
                    Some(values.value(row).to_string())
                };
                by_name.insert(names.value(row).to_string(), parsed);
            }
        }
        let Some(scalar) = &view.scalar else {
            return Ok(None);
        };
        let mut values = Vec::with_capacity(scalar.values.len());
        for (index, spec) in scalar.values.iter().enumerate() {
            let Some(entry) = by_name.get(&index.to_string()) else {
                return Ok(None);
            };
            if spec.result.is_empty() {
                return Ok(None);
            }
            let Ok(data_type) = decode_data_type(&spec.result) else {
                return Ok(None);
            };
            let value = match entry {
                Some(text) => match decode_scalar_state_value(text, &data_type) {
                    Some(value) => value,
                    None => return Ok(None),
                },
                None => match ScalarValue::try_from(&data_type) {
                    Ok(value) => value,
                    Err(_) => return Ok(None),
                },
            };
            values.push(value);
        }
        Ok(Some(values))
    }

    /// Open the scalar-values state table of a row view, creating and
    /// registering it first when `create` holds and none exists yet.
    async fn open_row_scalar_state(
        &self,
        view: &RowView,
        create: bool,
    ) -> Result<Option<IvmTable>> {
        let scalar = view.scalar.as_ref();
        if scalar.is_none_or(|scalar| scalar.values.is_empty()) {
            return Ok(None);
        }
        if let Some(existing) = self
            .metadata
            .get_state(&view.view_id, StateRole::RowScalarValues)
            .await?
        {
            return self.open_table_by_id(&existing.table_id).await.map(Some);
        }
        if !create {
            return Ok(None);
        }
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
            Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
            Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
        ]));
        let mut options = IvmTableOptions::new(
            format!("{}__ivm_row_scalar_{suffix}", view.mv.table_name),
            format!("{}__ivm_row_scalar_{suffix}", view.mv.table_path),
            schema,
        )
        .with_namespace(view.mv.namespace.clone())
        .with_domain(view.mv.domain.clone())
        .with_creator(view.mv.creator.clone())
        .with_primary_keys(vec!["name".to_string()])
        .with_cdc_column(IVM_ROW_KINDS_COLUMN)
        .with_file_format(crate::table::keyed_state_file_format());
        options.hash_bucket_num = view.mv.hash_bucket_num.clone();
        let table = create_ivm_table(&self.client, options).await?;
        self.metadata
            .register_state(&view.view_id, StateRole::RowScalarValues, &table)
            .await?;
        Ok(Some(table))
    }

    /// Read the persisted additive accumulators, keyed by subquery index.
    async fn read_row_scalar_accumulators(
        &self,
        view: &RowView,
    ) -> Result<std::collections::HashMap<usize, RowScalarAccumulator>> {
        let mut accumulators = std::collections::HashMap::new();
        let Some(state) = self.open_row_scalar_accumulator_state(view, false).await?
        else {
            return Ok(accumulators);
        };
        let context = refresh_session();
        context
            .register_table("scalar_accumulator", Arc::new(self.table_provider(&state)))
            .map_err(|error| report!("cannot register scalar accumulator: {error}"))?;
        let batches = context
            .sql(
                "SELECT name, sum_value, count_value, \"__ivm_epoch\" FROM scalar_accumulator",
            )
            .await
            .map_err(|error| report!("cannot read scalar accumulator: {error}"))?
            .collect()
            .await?;
        for batch in &batches {
            let names = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>();
            let sums = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>();
            let counts = batch
                .column(2)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>();
            let epochs = batch
                .column(3)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>();
            let (Some(names), Some(sums), Some(counts), Some(epochs)) =
                (names, sums, counts, epochs)
            else {
                continue;
            };
            for row in 0..batch.num_rows() {
                if sums.is_null(row) || counts.is_null(row) || epochs.is_null(row) {
                    continue;
                }
                if let Ok(index) = names.value(row).parse::<usize>() {
                    accumulators.insert(
                        index,
                        RowScalarAccumulator {
                            sum: sums.value(row),
                            count: counts.value(row),
                            epoch: epochs.value(row),
                        },
                    );
                }
            }
        }
        Ok(accumulators)
    }

    /// Open (and when `create` holds, create) the additive accumulator state
    /// of a row view's decomposable scalar subqueries.
    async fn open_row_scalar_accumulator_state(
        &self,
        view: &RowView,
        create: bool,
    ) -> Result<Option<IvmTable>> {
        let scalar = view.scalar.as_ref();
        if scalar.is_none_or(|scalar| {
            !scalar.values.iter().any(|value| value.aggregate.is_some())
        }) {
            return Ok(None);
        }
        if let Some(existing) = self
            .metadata
            .get_state(&view.view_id, StateRole::RowScalarAccumulator)
            .await?
        {
            return self.open_table_by_id(&existing.table_id).await.map(Some);
        }
        if !create {
            return Ok(None);
        }
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("sum_value", DataType::Float64, true),
            Field::new("count_value", DataType::Int64, true),
            Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
            Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
        ]));
        let mut options = IvmTableOptions::new(
            format!("{}__ivm_row_scalar_acc_{suffix}", view.mv.table_name),
            format!("{}__ivm_row_scalar_acc_{suffix}", view.mv.table_path),
            schema,
        )
        .with_namespace(view.mv.namespace.clone())
        .with_domain(view.mv.domain.clone())
        .with_creator(view.mv.creator.clone())
        .with_primary_keys(vec!["name".to_string()])
        .with_cdc_column(IVM_ROW_KINDS_COLUMN)
        .with_file_format(crate::table::keyed_state_file_format());
        options.hash_bucket_num = view.mv.hash_bucket_num.clone();
        let table = create_ivm_table(&self.client, options).await?;
        self.metadata
            .register_state(&view.view_id, StateRole::RowScalarAccumulator, &table)
            .await?;
        Ok(Some(table))
    }

    /// Persist updated additive accumulators (delete + insert per subquery
    /// index), matching [`Self::persist_row_scalar_values`].
    async fn persist_row_scalar_accumulators(
        &self,
        view: &RowView,
        accumulators: &[Option<RowScalarAccumulator>],
        epoch: i64,
    ) -> Result<Vec<String>> {
        if accumulators.iter().all(Option::is_none) {
            return Ok(Vec::new());
        }
        let Some(state) = self.open_row_scalar_accumulator_state(view, true).await?
        else {
            return Ok(Vec::new());
        };
        let context = refresh_session();
        let unions = accumulators
            .iter()
            .enumerate()
            .filter_map(|(index, accumulator)| {
                let accumulator = (*accumulator)?;
                Some(format!(
                    "SELECT '{index}' AS name, CAST({} AS DOUBLE) AS sum_value, CAST({} AS BIGINT) AS count_value",
                    accumulator.sum, accumulator.count
                ))
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        if unions.is_empty() {
            return Ok(Vec::new());
        }
        let base = context
            .sql(&unions)
            .await
            .map_err(|error| report!("cannot build scalar accumulator rows: {error}"))?;
        // The epoch is part of the state row so a replayed window can see the
        // delta already landed and skip it.
        let ops = base
            .clone()
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?
            .union(
                base.with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                    .with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
            )?
            .sort_by(vec![
                column_expr("name"),
                column_expr(IVM_EPOCH_COLUMN),
                column_expr(IVM_ROW_KINDS_COLUMN),
            ])?;
        let outcome = append_dataframe(&state, &self.client, ops).await?;
        Ok(outcome.commit_ids)
    }

    /// Compute the initial scalar values and additive accumulators from the
    /// full scalar input tables, for a row view rebuild.
    async fn initialize_row_scalar_state(
        &self,
        view: &RowView,
        context: &SessionContext,
        epoch: i64,
    ) -> Result<Option<(Vec<ScalarValue>, Vec<Option<RowScalarAccumulator>>)>> {
        let Some(scalar) = &view.scalar else {
            return Ok(None);
        };
        if scalar.values.is_empty() || view.mv.primary_keys != view.source.primary_keys {
            return Ok(None);
        }
        let mut values = Vec::with_capacity(scalar.values.len());
        let mut accumulators = Vec::with_capacity(scalar.values.len());
        for spec in &scalar.values {
            let Some(aggregate) = &spec.aggregate else {
                return Ok(None);
            };
            let Some(argument) = aggregate.argument.as_deref() else {
                return Ok(None);
            };
            let Some((name, _)) = scalar
                .tables
                .iter()
                .find(|(_, table)| table.table_id == aggregate.table_id)
            else {
                return Ok(None);
            };
            let filter = aggregate
                .filter
                .as_deref()
                .map(|filter| format!(" WHERE ({filter})"))
                .unwrap_or_default();
            let sql = format!(
                "SELECT CAST(COALESCE(SUM(CAST(({argument}) AS DOUBLE)), 0.0) AS DOUBLE) AS sum_value, \
                        CAST(COUNT(({argument})) AS BIGINT) AS count_value \
                 FROM {name}{filter}"
            );
            let batches = match context.sql(&sql).await {
                Ok(frame) => match frame.collect().await {
                    Ok(batches) => batches,
                    Err(_) => return Ok(None),
                },
                Err(_) => return Ok(None),
            };
            let Some(batch) = batches.iter().find(|batch| batch.num_rows() > 0) else {
                return Ok(None);
            };
            let Some(sums) = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
            else {
                return Ok(None);
            };
            let Some(counts) = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
            else {
                return Ok(None);
            };
            if sums.is_null(0) || counts.is_null(0) {
                return Ok(None);
            }
            let mut sum = sums.value(0);
            let count = counts.value(0);
            if count < 0 {
                return Ok(None);
            }
            if count == 0 {
                sum = 0.0;
            } else if !sum.is_finite() {
                return Ok(None);
            }
            let value = match finalize_row_scalar_value(&aggregate.function, sum, count) {
                Ok(value) => value,
                Err(_) => return Ok(None),
            };
            if let Some(value) = value
                && !value.is_finite()
            {
                return Ok(None);
            }
            let value = match row_scalar_value_from_f64(spec, value) {
                Ok(value) => value,
                Err(_) => return Ok(None),
            };
            values.push(value);
            accumulators.push(Some(RowScalarAccumulator { sum, count, epoch }));
        }
        Ok(Some((values, accumulators)))
    }

    /// Persist the scalar values a successful refresh evaluated, replacing
    /// the previous refresh's rows (delete + insert per subquery index).
    async fn persist_row_scalar_values(
        &self,
        view: &RowView,
        values: &[ScalarValue],
        epoch: i64,
    ) -> Result<Vec<String>> {
        let Some(state) = self.open_row_scalar_state(view, true).await? else {
            return Ok(Vec::new());
        };
        let context = refresh_session();
        let unions = values
            .iter()
            .enumerate()
            .map(|(index, value)| match encode_scalar_state_value(value) {
                Some(value) => format!(
                    "SELECT '{}' AS name, {} AS value",
                    index,
                    super::sql_literal(&value)
                ),
                None => {
                    format!("SELECT '{}' AS name, CAST(NULL AS VARCHAR) AS value", index)
                }
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        // Column order must match the state table schema (the writer casts
        // batches positionally): name, value, rowKinds, __ivm_epoch.
        let base = context
            .sql(&unions)
            .await
            .map_err(|error| report!("cannot build scalar state rows: {error}"))?;
        let ops = base
            .clone()
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?
            .union(
                base.with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                    .with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
            )?
            .sort_by(vec![
                column_expr("name"),
                column_expr(IVM_EPOCH_COLUMN),
                column_expr(IVM_ROW_KINDS_COLUMN),
            ])?;
        let outcome = append_dataframe(&state, &self.client, ops).await?;
        Ok(outcome.commit_ids)
    }

    /// Rebuild a projection/filter view from the full source state.
    pub async fn rebuild_row(&self, view: &RowView) -> Result<i64> {
        self.register_row_view(view).await?;
        validate_row_view(view).await?;

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.mv.truncate(&self.client).await?;
        // Persisted scalar values belong to the previous definition; the
        // next incremental refresh re-observes and stores fresh ones.
        if let Some(state) = self.open_row_scalar_state(view, false).await? {
            state.truncate(&self.client).await?;
        }
        if let Some(state) = self.open_row_scalar_accumulator_state(view, false).await? {
            state.truncate(&self.client).await?;
        }

        let baseline = self
            .source_baseline_for_filter(&view.source, view.filter.as_deref())
            .await?;
        // The scalar-input tables are watched sources too: their cursors must
        // start at the rebuilt snapshot, otherwise the first incremental
        // window would replay every historical file and double-count the
        // additive scalar accumulator.
        let scalar_baselines = match &view.scalar {
            Some(scalar) => {
                let mut baselines = Vec::with_capacity(scalar.tables.len());
                for (_, table) in &scalar.tables {
                    baselines.push(self.source_baseline(table).await?);
                }
                baselines
            }
            None => Vec::new(),
        };
        let mut to_versions = baseline.to_versions.clone();
        let mut cursors = baseline.cursors.clone();
        for scalar_baseline in &scalar_baselines {
            to_versions.extend(scalar_baseline.to_versions.iter().cloned());
            cursors.extend(scalar_baseline.cursors.iter().cloned());
        }
        let mv_versions_before =
            output_partition_versions(&self.client, &view.mv).await?;
        let record = match self
            .metadata
            .begin_epoch(
                &view.view_id,
                &format!("rebuild:{generation}"),
                &to_versions,
                &mv_versions_before,
            )
            .await?
        {
            BeginEpoch::Committed(record) => {
                self.advance_cursors(&view.view_id, cursors).await?;
                self.metadata
                    .set_view_status(&view.view_id, "active")
                    .await?;
                return Ok(record.epoch);
            }
            BeginEpoch::Created(record) | BeginEpoch::Pending(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        let context = if view.scalar.is_some() {
            self.scalar_context_with_state(view).await?
        } else {
            refresh_session()
        };
        let initial_scalar_state = if view.scalar.is_some() {
            self.initialize_row_scalar_state(view, &context, epoch)
                .await?
        } else {
            None
        };
        let mut rows = filter_deletes(
            self.groups_table_frame(&context, &view.source, baseline.groups.clone())?,
            change_column(&view.source),
        )?;
        let predicate = if let Some((values, _)) = &initial_scalar_state {
            match row_filter_predicate_with_values(&context, view, values).await? {
                Some(predicate) => Some(predicate),
                None => row_filter_predicate(&context, view).await?,
            }
        } else {
            row_filter_predicate(&context, view).await?
        };
        if let Some(predicate) = predicate {
            rows = rows.filter(predicate)?;
        }
        let output_exprs = row_projection(view, &context)?;
        // State writes precede the target write so the commit plan is complete
        // when the target is staged.
        if let Some((values, accumulators)) = &initial_scalar_state {
            commit_ids.extend(
                self.persist_row_scalar_accumulators(view, accumulators, epoch)
                    .await?,
            );
            commit_ids.extend(self.persist_row_scalar_values(view, values, epoch).await?);
        }
        commit_ids.extend(
            append_dataframe(
                &view.mv,
                &self.client,
                rows.select(output_exprs.clone())
                    .map_err(|error| {
                        report!(
                            "row view {}: projection {output_exprs:?}: {error}",
                            view.view_id
                        )
                    })?
                    .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                    .with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
            )
            .await?
            .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, cursors).await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }
}
