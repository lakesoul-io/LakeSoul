// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The incremental aggregate views: `SUM`/`COUNT`/`AVG`, `MIN`/`MAX`,
//! `COUNT(DISTINCT)`/`SUM(DISTINCT)`, their value-count state and the
//! `GROUPING SETS`/`ROLLUP`/`CUBE` sets.

use super::*;

/// A `SUM`/`COUNT` view over a source table.
#[derive(Debug, Clone)]
pub struct SumCountView {
    /// The view id.
    pub view_id: String,
    /// The source table: append-only, or keyed (upsert) when it has primary
    /// keys.
    pub source: IvmTable,
    /// The materialized view table.
    pub mv: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to
    /// [`Self::group_keys`]; empty means every key is a plain column.
    pub group_exprs: Vec<String>,
    /// The summed column; `None` counts rows only.
    pub value_column: Option<String>,
    /// The summed expression when the argument is not a plain column
    /// (`SUM(v * 2)`); mutually exclusive with [`Self::value_column`].
    pub value_expr: Option<String>,
    /// The column whose non-NULL values a `COUNT(column)` aggregate counts;
    /// `None` falls back to [`Self::value_column`].
    pub count_column: Option<String>,
    /// The `FILTER (WHERE ...)` predicate of the summed column and the
    /// non-NULL count; `None` when they are unfiltered.  The row count is
    /// never filtered, so a group with no matching row stays with a NULL
    /// value.
    pub aggregate_filter: Option<String>,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized columns.
    pub having: Option<String>,
    /// `true` for an `AVG` view: the MV additionally holds
    /// [`IVM_AVG_COLUMN`].
    pub average: bool,
}

impl SumCountView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_key: impl Into<String>,
        value_column: Option<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys: vec![group_key.into()],
            group_exprs: Vec::new(),
            value_column,
            value_expr: None,
            count_column: None,
            aggregate_filter: None,
            filter: None,
            having: None,
            average: false,
        }
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        value_column: Option<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            value_column,
            value_expr: None,
            count_column: None,
            aggregate_filter: None,
            filter: None,
            having: None,
            average: false,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// Aggregate over a rendered scalar expression (`SUM(v * 2)`).
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    /// Group by rendered expressions parallel to the group keys
    /// (`SELECT v % 10 AS bucket ... GROUP BY bucket`).
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    /// Materialize the non-NULL count of `count_column` (a `COUNT(column)`
    /// aggregate).
    pub fn with_count_column(mut self, count_column: impl Into<String>) -> Self {
        self.count_column = Some(count_column.into());
        self
    }

    /// Only rows matching `aggregate_filter` contribute to the summed column
    /// and the non-NULL count (an aggregate `FILTER (WHERE ...)`); the row
    /// count stays unfiltered.
    pub fn with_aggregate_filter(mut self, aggregate_filter: impl Into<String>) -> Self {
        self.aggregate_filter = Some(aggregate_filter.into());
        self
    }

    /// Materialize the average as well; the value column must be numeric.
    pub fn with_average(mut self) -> Self {
        self.average = true;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::SumCount {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            count_column: self.count_column.clone(),
            aggregate_filter: self.aggregate_filter.clone(),
            filter: self.filter.clone(),
            having: self.having.clone(),
            average: self.average,
        }
    }
}

/// The schema of a [`SumCountView`] materialized view.
pub fn sum_count_mv_schema(group_key: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(group_key, DataType::Int64, false),
        Field::new(IVM_SUM_COLUMN, DataType::Int64, false),
        Field::new(IVM_COUNT_COLUMN, DataType::Int64, false),
        Field::new(IVM_NONNULL_COUNT_COLUMN, DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]))
}

/// The aggregation a value-count view derives from a group's value counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueAgg {
    Min,
    Max,
    DistinctCount,
    DistinctSum,
}

impl ValueAgg {
    fn result_type(self, value_type: &DataType) -> Result<DataType> {
        match self {
            ValueAgg::Min | ValueAgg::Max => Ok(value_type.clone()),
            ValueAgg::DistinctCount => Ok(DataType::Int64),
            ValueAgg::DistinctSum => sum_result_type(value_type),
        }
    }

    fn sql(self, value_column: &str) -> String {
        let column = quote_ident(value_column);
        match self {
            ValueAgg::Min => format!("min({column})"),
            ValueAgg::Max => format!("max({column})"),
            // SQL distinct aggregates ignore NULL values; `count(distinct ...)`
            // also yields 0 for a group that only holds NULLs.
            ValueAgg::DistinctCount => format!("count(distinct {column})"),
            ValueAgg::DistinctSum => format!("sum(distinct {column})"),
        }
    }
}

impl From<MinMaxKind> for ValueAgg {
    fn from(kind: MinMaxKind) -> Self {
        match kind {
            MinMaxKind::Min => ValueAgg::Min,
            MinMaxKind::Max => ValueAgg::Max,
        }
    }
}

impl From<DistinctAggKind> for ValueAgg {
    fn from(kind: DistinctAggKind) -> Self {
        match kind {
            DistinctAggKind::Count => ValueAgg::DistinctCount,
            DistinctAggKind::Sum => ValueAgg::DistinctSum,
        }
    }
}

/// A borrowed description of a value-count view, shared by the MIN/MAX and
/// DISTINCT aggregate refresh paths.
struct ValueCountView<'a> {
    view_id: &'a str,
    source: &'a IvmTable,
    mv: &'a IvmTable,
    state: &'a IvmTable,
    group_keys: &'a [String],
    /// The rendered group expressions, parallel to `group_keys`.
    group_exprs: &'a [String],
    value_column: Option<&'a str>,
    value_expr: Option<&'a str>,
    agg: ValueAgg,
    filter: Option<&'a str>,
    having: Option<&'a str>,
}

/// Validate that a grouping-sets view can be maintained.
fn validate_grouping_sets_view(view: &GroupingSetsView) -> Result<()> {
    if view.groupings.is_empty() {
        return Err(report!(
            "grouping sets view {} needs at least one grouping set",
            view.view_id
        ));
    }
    for set in &view.groupings {
        for index in set {
            if *index >= view.group_keys.len() {
                return Err(report!(
                    "grouping sets view {}: key index {index} is out of range",
                    view.view_id
                ));
            }
        }
    }
    if view.group_exprs.is_empty() {
        for key in &view.group_keys {
            view.source.schema.field_with_name(key).map_err(|_| {
                report!(
                    "grouping sets view {}: key column {key} is not in the source",
                    view.view_id
                )
            })?;
        }
    } else {
        group_key_fields(&view.source.schema, &view.group_keys, &view.group_exprs)?;
    }
    if view.source.primary_keys.is_empty() && view.source.cdc_column.is_some() {
        return Err(report!(
            "grouping sets view {}: an append-only changelog source is not maintained",
            view.view_id
        ));
    }
    validate_having(&view.view_id, &view.mv.schema, view.having.as_deref())?;
    if !view.aggregates.is_empty() {
        let mut names = std::collections::HashSet::new();
        for (call, column, _) in &view.aggregates {
            if call.is_empty() || column.is_empty() {
                return Err(report!(
                    "grouping sets view {} has an empty aggregate",
                    view.view_id
                ));
            }
            if !names.insert(column.as_str()) {
                return Err(report!(
                    "grouping sets view {}: column {column} is materialized twice",
                    view.view_id
                ));
            }
        }
        return Ok(());
    }
    if view.value_expr.is_some() && view.value_column.is_some() {
        return Err(report!(
            "grouping sets view {}: a value column and a value expression are \
             mutually exclusive",
            view.view_id
        ));
    }
    if let Some(expression) = &view.value_expr {
        let (data_type, _) = expression_type(&view.source.schema, expression)?;
        if view.average {
            avg_result_type(&data_type)?;
        }
        sum_result_type(&data_type)?;
    } else if let Some(column) = &view.value_column {
        let value_type = field_type(&view.source.schema, column)?;
        if view.average {
            avg_result_type(&value_type)?;
        }
        sum_result_type(&value_type)?;
    }
    if let Some(filter) = &view.filter {
        let context = refresh_session();
        parse_filter(&context, &view.source.schema, filter)?;
    }
    if let Some(filter) = &view.aggregate_filter {
        let context = refresh_session();
        parse_filter(&context, &view.source.schema, filter)?;
    }
    Ok(())
}

/// A `MIN`/`MAX` view over a source table.
///
/// The materialized view holds one row per group; the value distribution of
/// every group is kept in a value-count state table (`(group, value) -> count`)
/// so updates and deletes can retract the previous value and recompute the
/// affected groups.
#[derive(Debug, Clone)]
pub struct MinMaxView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table.
    pub mv: IvmTable,
    /// The value-count state table, created from [`min_max_state_schema`] with
    /// `(group_key, value)` as merge key.
    pub state: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to
    /// [`Self::group_keys`]; empty means every key is a plain column.
    pub group_exprs: Vec<String>,
    /// The min/max value column; `None` when the argument is an expression.
    pub value_column: Option<String>,
    /// The rendered min/max value expression.
    pub value_expr: Option<String>,
    /// Whether the minimum or the maximum is maintained.
    pub min_max: MinMaxKind,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized columns.
    pub having: Option<String>,
}

impl MinMaxView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        state: IvmTable,
        group_key: impl Into<String>,
        value_column: impl Into<String>,
        min_max: MinMaxKind,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            state,
            group_keys: vec![group_key.into()],
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            min_max,
            filter: None,
            having: None,
        }
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        state: IvmTable,
        group_keys: Vec<String>,
        value_column: impl Into<String>,
        min_max: MinMaxKind,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            state,
            group_keys,
            group_exprs: Vec::new(),
            value_column: Some(value_column.into()),
            value_expr: None,
            min_max,
            filter: None,
            having: None,
        }
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// Aggregate over a rendered scalar expression (`MIN(v * 2)`).
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::MinMax {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            state_table_id: self.state.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            min_max: self.min_max,
            filter: self.filter.clone(),
            having: self.having.clone(),
        }
    }
}

/// A `COUNT(DISTINCT)`/`SUM(DISTINCT)` view over a source table.
///
/// It shares the value-count state table with [`MinMaxView`]: every distinct
/// value of a group is kept with its row count, and the materialized view
/// holds the number (or the sum) of the distinct values with a positive count.
#[derive(Debug, Clone)]
pub struct DistinctAggView {
    /// The view id.
    pub view_id: String,
    /// The source table (append-only or keyed/upsert).
    pub source: IvmTable,
    /// The materialized view table.
    pub mv: IvmTable,
    /// The value-count state table, created from
    /// [`value_count_state_schema`] with `(group_key, value)` as merge key.
    pub state: IvmTable,
    /// The group key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to
    /// [`Self::group_keys`]; empty means every key is a plain column.
    pub group_exprs: Vec<String>,
    /// The distinct value column.
    pub value_column: String,
    /// The distinct value columns of a multi-column `COUNT(DISTINCT a, b)`;
    /// empty for the single-column shape, which uses [`Self::value_column`].
    pub value_columns: Vec<String>,
    /// Whether the distinct count or the distinct sum is maintained.
    pub agg: DistinctAggKind,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized columns.
    pub having: Option<String>,
}

impl DistinctAggView {
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        state: IvmTable,
        group_key: impl Into<String>,
        value_column: impl Into<String>,
        agg: DistinctAggKind,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            state,
            group_keys: vec![group_key.into()],
            group_exprs: Vec::new(),
            value_column: value_column.into(),
            value_columns: Vec::new(),
            agg,
            filter: None,
            having: None,
        }
    }

    /// A new view over several group key columns.
    pub fn new_with_group_keys(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        state: IvmTable,
        group_keys: Vec<String>,
        value_column: impl Into<String>,
        agg: DistinctAggKind,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            state,
            group_keys,
            group_exprs: Vec::new(),
            value_column: value_column.into(),
            value_columns: Vec::new(),
            agg,
            filter: None,
            having: None,
        }
    }

    /// Maintain a multi-column `COUNT(DISTINCT a, b)` by recomputing the
    /// affected groups; the first column is kept as the primary value column.
    pub fn with_value_columns(mut self, value_columns: Vec<String>) -> Self {
        if let Some(first) = value_columns.first() {
            self.value_column = first.clone();
        }
        self.value_columns = value_columns;
        self
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    /// The recompute description of a multi-column distinct count.
    fn recompute_parts(&self) -> RecomputeParts<'_> {
        RecomputeParts {
            lookup: None,
            view_id: &self.view_id,
            source: &self.source,
            mv: &self.mv,
            group_keys: &self.group_keys,
            group_exprs: &self.group_exprs,
            aggregate_call: format!(
                "count(distinct {})",
                quoted_list(&self.value_columns)
            ),
            // The distinct-count MV column matches the value-count schema.
            column: IVM_VALUE_COLUMN.to_string(),
            filter: self.filter.as_deref(),
            having: self.having.as_deref(),
            distinct_columns: Some(&self.value_columns),
            extra_aggregates: Vec::new(),
        }
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::DistinctAgg {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            state_table_id: self.state.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            value_column: self.value_column.clone(),
            value_columns: self.value_columns.clone(),
            agg: self.agg,
            filter: self.filter.clone(),
            having: self.having.clone(),
        }
    }
}

/// A `GROUP BY GROUPING SETS`/`ROLLUP`/`CUBE` view over a keyed or plain
/// append-only source with
/// the `SUM`/`COUNT`/`AVG` aggregates.
///
/// Every grouping set is maintained over the same MV: a row carries its
/// grouping index and the flat key columns, and the keys a set does not group
/// by are NULL, so rows of different sets never collide.
#[derive(Debug, Clone)]
pub struct GroupingSetsView {
    /// The view id.
    pub view_id: String,
    /// The source table (keyed).
    pub source: IvmTable,
    /// The materialized view table, created from
    /// [`grouping_sets_mv_schema_for`].
    pub mv: IvmTable,
    /// The flat key columns.
    pub group_keys: Vec<String>,
    /// The rendered group expressions, parallel to [`Self::group_keys`].
    pub group_exprs: Vec<String>,
    /// Each grouping set as indices into [`Self::group_keys`].
    pub groupings: Vec<Vec<usize>>,
    /// The summed column.
    pub value_column: Option<String>,
    /// A rendered value expression; mutually exclusive with
    /// [`Self::value_column`].
    pub value_expr: Option<String>,
    /// A `COUNT(column)` column.
    pub count_column: Option<String>,
    /// The shared aggregate `FILTER (WHERE ...)` predicate.
    pub aggregate_filter: Option<String>,
    /// Whether the view also materializes `AVG`.
    pub average: bool,
    /// The materialized `GROUPING(key)` columns.
    pub grouping_columns: Vec<GroupingColumn>,
    /// A general aggregate list (empty keeps the SUM/COUNT/AVG layout).
    pub aggregates: Vec<(String, String, DataType)>,
    /// An optional filter the contributing rows must satisfy.
    pub filter: Option<String>,
    /// An optional `HAVING` predicate over the materialized columns.
    pub having: Option<String>,
}

impl GroupingSetsView {
    /// A new view over `group_keys` with the given grouping sets.
    pub fn new(
        view_id: impl Into<String>,
        source: IvmTable,
        mv: IvmTable,
        group_keys: Vec<String>,
        groupings: Vec<Vec<usize>>,
        value_column: Option<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            source,
            mv,
            group_keys,
            group_exprs: Vec::new(),
            groupings,
            value_column,
            value_expr: None,
            count_column: None,
            aggregate_filter: None,
            average: false,
            grouping_columns: Vec::new(),
            aggregates: Vec::new(),
            filter: None,
            having: None,
        }
    }

    /// Group by rendered expressions parallel to the group keys.
    pub fn with_group_exprs(mut self, group_exprs: Vec<String>) -> Self {
        self.group_exprs = group_exprs;
        self
    }

    /// Sum a rendered expression instead of a column.
    pub fn with_value_expr(mut self, value_expr: impl Into<String>) -> Self {
        self.value_expr = Some(value_expr.into());
        self.value_column = None;
        self
    }

    /// Also maintain `COUNT(column)`.
    pub fn with_count_column(mut self, count_column: impl Into<String>) -> Self {
        self.count_column = Some(count_column.into());
        self
    }

    /// Filter the aggregates with a predicate over the source rows.
    pub fn with_aggregate_filter(mut self, filter: impl Into<String>) -> Self {
        self.aggregate_filter = Some(filter.into());
        self
    }

    /// Also materialize `AVG`.
    pub fn with_average(mut self, average: bool) -> Self {
        self.average = average;
        self
    }

    /// Materialize `GROUPING(key)` columns.
    pub fn with_grouping_columns(
        mut self,
        grouping_columns: Vec<GroupingColumn>,
    ) -> Self {
        self.grouping_columns = grouping_columns;
        self
    }

    /// Recompute a general aggregate list per grouping set instead of the
    /// incremental SUM/COUNT/AVG layout.
    pub fn with_aggregates(
        mut self,
        aggregates: Vec<(String, String, DataType)>,
    ) -> Self {
        self.aggregates = aggregates;
        self
    }

    /// Only rows matching `filter` contribute to the view.
    pub fn with_filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// Only groups matching `having` stay in the view.
    pub fn with_having(mut self, having: impl Into<String>) -> Self {
        self.having = Some(having.into());
        self
    }

    fn to_spec(&self) -> Result<ViewSpec> {
        Ok(ViewSpec::GroupingSets {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            group_keys: self.group_keys.clone(),
            group_exprs: self.group_exprs.clone(),
            groupings: self.groupings.clone(),
            value_column: self.value_column.clone(),
            value_expr: self.value_expr.clone(),
            count_column: self.count_column.clone(),
            aggregate_filter: self.aggregate_filter.clone(),
            average: self.average,
            grouping_columns: self.grouping_columns.clone(),
            aggregates: self
                .aggregates
                .iter()
                .map(|(call, column, data_type)| {
                    Ok(MultiAggSpec {
                        call: call.clone(),
                        column: column.clone(),
                        result: encode_data_type(data_type)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            filter: self.filter.clone(),
            having: self.having.clone(),
        })
    }
}

/// The schema of a value-count materialized view (MIN/MAX,
/// COUNT(DISTINCT), SUM(DISTINCT)): one row per group with the aggregated
/// value.
pub fn value_count_mv_schema(group_key: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(group_key, DataType::Int64, false),
        Field::new(IVM_VALUE_COLUMN, DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]))
}

/// The schema of a [`MinMaxView`] materialized view. Alias of
/// [`value_count_mv_schema`].
pub fn min_max_mv_schema(group_key: &str) -> SchemaRef {
    value_count_mv_schema(group_key)
}

/// The schema of a [`DistinctAggView`] materialized view. Alias of
/// [`value_count_mv_schema`].
pub fn distinct_agg_mv_schema(group_key: &str) -> SchemaRef {
    value_count_mv_schema(group_key)
}

/// The schema of a value-count state table: `(group, value) -> count`.
///
/// Create it with `(group_key, value)` as primary keys and the group key as its
/// bucket prefix so a group can be probed by key.
pub fn value_count_state_schema(group_key: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(group_key, DataType::Int64, false),
        Field::new(IVM_VALUE_COLUMN, DataType::Int64, false),
        Field::new(IVM_VALUE_COUNT_COLUMN, DataType::Int64, false),
        Field::new(IVM_ROW_KINDS_COLUMN, DataType::Utf8, false),
        Field::new(IVM_EPOCH_COLUMN, DataType::Int64, false),
    ]))
}

/// The schema of the [`MinMaxView`] value-count state table. Alias of
/// [`value_count_state_schema`].
pub fn min_max_state_schema(group_key: &str) -> SchemaRef {
    value_count_state_schema(group_key)
}

/// The result type of a distinct aggregate's materialized value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueResultKind {
    /// `MIN(value)`: the value type.
    Min,
    /// `MAX(value)`: the value type.
    Max,
    /// `COUNT(DISTINCT value)`: `Int64`.
    DistinctCount,
    /// `SUM(DISTINCT value)`: the sum result type.
    DistinctSum,
}

impl From<MinMaxKind> for ValueResultKind {
    fn from(kind: MinMaxKind) -> Self {
        match kind {
            MinMaxKind::Min => ValueResultKind::Min,
            MinMaxKind::Max => ValueResultKind::Max,
        }
    }
}

impl From<DistinctAggKind> for ValueResultKind {
    fn from(kind: DistinctAggKind) -> Self {
        match kind {
            DistinctAggKind::Count => ValueResultKind::DistinctCount,
            DistinctAggKind::Sum => ValueResultKind::DistinctSum,
        }
    }
}

/// The schema of a `SUM`/`COUNT` view with optional group and value
/// expressions.
#[allow(clippy::too_many_arguments)]
pub fn sum_count_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
    average: bool,
) -> Result<SchemaRef> {
    let key_fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    let value_type = match (value_expr, value_column) {
        (Some(value_expr), _) => expression_type(source_schema, value_expr)?.0,
        (None, Some(column)) => field_type(source_schema, column)?,
        (None, None) => DataType::Int64,
    };
    let average_type = average.then(|| avg_result_type(&value_type)).transpose()?;
    let sum_type = match (value_expr, value_column) {
        (None, None) => DataType::Int64,
        _ if average => avg_sum_data_type(&value_type)?,
        _ => sum_result_type(&value_type)?,
    };
    sum_count_schema_for(key_fields, sum_type, average_type)
}

/// The schema of a [`GroupingSetsView`] materialized view: the grouping index,
/// every flat key (forced nullable, because a set that does not group by a key
/// materializes NULL there) and the SUM/COUNT/AVG columns.
pub fn grouping_sets_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
    average: bool,
    grouping_columns: &[GroupingColumn],
    aggregates: &[(String, DataType)],
) -> Result<SchemaRef> {
    let mut fields: Vec<arrow_schema::FieldRef> = vec![Arc::new(Field::new(
        IVM_GROUPING_COLUMN,
        DataType::Int64,
        false,
    ))];
    if group_exprs.is_empty() {
        for key in group_keys {
            let field = source_schema.field_with_name(key)?;
            fields.push(Arc::new(Field::new(
                key.clone(),
                field.data_type().clone(),
                true,
            )));
        }
    } else {
        if group_exprs.len() != group_keys.len() {
            return Err(report!(
                "grouping sets view: group_keys and group_exprs are not parallel"
            ));
        }
        for (key, expression) in group_keys.iter().zip(group_exprs) {
            let (data_type, _) = expression_type(source_schema, expression)?;
            fields.push(Arc::new(Field::new(key.clone(), data_type, true)));
        }
    }
    if !aggregates.is_empty() {
        let mut fields: Vec<arrow_schema::FieldRef> = vec![Arc::new(Field::new(
            IVM_GROUPING_COLUMN,
            DataType::Int64,
            false,
        ))];
        for (index, key) in group_keys.iter().enumerate() {
            let data_type = if group_exprs.is_empty() {
                field_type(source_schema, key)?
            } else {
                let expression = group_exprs.get(index).ok_or_else(|| {
                    report!(
                        "grouping sets view: group_keys and group_exprs are not parallel"
                    )
                })?;
                expression_type(source_schema, expression)?.0
            };
            fields.push(Arc::new(Field::new(key.clone(), data_type, true)));
        }
        for (column, data_type) in aggregates {
            fields.push(Arc::new(Field::new(
                column.clone(),
                data_type.clone(),
                true,
            )));
        }
        for grouping in grouping_columns {
            fields.push(Arc::new(Field::new(
                grouping.name.clone(),
                DataType::Int32,
                false,
            )));
        }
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
        return Ok(Arc::new(Schema::new(fields)));
    }
    let value_type = match (value_expr, value_column) {
        (Some(value_expr), _) => expression_type(source_schema, value_expr)?.0,
        (None, Some(column)) => field_type(source_schema, column)?,
        (None, None) => DataType::Int64,
    };
    let average_type = average.then(|| avg_result_type(&value_type)).transpose()?;
    let sum_type = match (value_expr, value_column) {
        (None, None) => DataType::Int64,
        _ if average => avg_sum_data_type(&value_type)?,
        _ => sum_result_type(&value_type)?,
    };
    let schema = sum_count_schema_for(fields, sum_type, average_type)?;
    if grouping_columns.is_empty() {
        return Ok(schema);
    }
    let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
    let position = fields.len() - 2;
    for (index, grouping) in grouping_columns.iter().enumerate() {
        fields.insert(
            position + index,
            Arc::new(Field::new(grouping.name.clone(), DataType::Int32, false)),
        );
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

pub fn sum_count_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: Option<&str>,
) -> Result<SchemaRef> {
    let sum_type = match value_column {
        Some(column) => sum_result_type(&field_type(source_schema, column)?)?,
        None => DataType::Int64,
    };
    sum_count_schema_for(key_fields(source_schema, group_keys)?, sum_type, None)
}

/// The schema of a `SUM`/`COUNT` view whose value is a rendered expression
/// (`SUM(v * 2)`).
pub fn sum_expr_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_expr: &str,
    average: bool,
) -> Result<SchemaRef> {
    let (data_type, _) = expression_type(source_schema, value_expr)?;
    let average_type = average.then(|| avg_result_type(&data_type)).transpose()?;
    let sum_type = if average {
        avg_sum_data_type(&data_type)?
    } else {
        sum_result_type(&data_type)?
    };
    sum_count_schema_for(
        key_fields(source_schema, group_keys)?,
        sum_type,
        average_type,
    )
}

/// The SQL expression finalizing an AVG value from its running sum and
/// non-NULL count.  Decimal results mimic DataFusion's decimal average:
/// divide the accumulator at its own scale (decimal division adds four scale
/// digits) and cast to the declared result type, preserving truncation toward
/// zero.  Other numeric results keep the Float64 ratio.
fn sum_count_avg_expression(
    schema: &Schema,
    sum_expr: &str,
    nonnull_expr: &str,
) -> String {
    let value_type =
        |name: &str| schema.field_with_name(name).map(|field| field.data_type());
    let sum_type = value_type(IVM_SUM_COLUMN).ok();
    let result_type = value_type(IVM_AVG_COLUMN).ok();
    let division = match (sum_type, result_type) {
        (
            Some(DataType::Decimal128(_, sum_scale)),
            Some(DataType::Decimal128(precision, scale)),
        ) => format!(
            "cast((cast({sum_expr} as decimal(38,{sum_scale})) / cast({nonnull_expr} as decimal(38,0))) as decimal({precision},{scale}))"
        ),
        (
            Some(DataType::Decimal128(_, sum_scale)),
            Some(DataType::Decimal256(precision, scale)),
        ) => format!(
            "cast((cast({sum_expr} as decimal(76,{sum_scale})) / cast({nonnull_expr} as decimal(76,0))) as decimal({precision},{scale}))"
        ),
        (
            Some(DataType::Decimal256(_, sum_scale)),
            Some(DataType::Decimal128(precision, scale)),
        ) => format!(
            "cast((cast({sum_expr} as decimal(76,{sum_scale})) / cast({nonnull_expr} as decimal(76,0))) as decimal({precision},{scale}))"
        ),
        (
            Some(DataType::Decimal256(_, sum_scale)),
            Some(DataType::Decimal256(precision, scale)),
        ) => format!(
            "cast((cast({sum_expr} as decimal(76,{sum_scale})) / cast({nonnull_expr} as decimal(76,0))) as decimal({precision},{scale}))"
        ),
        _ => format!("cast({sum_expr} as double) / cast({nonnull_expr} as double)"),
    };
    format!("case when {nonnull_expr} > 0 then {division} else null end")
}

/// Whether the AVG of a SumCountView has to be recomputed from the source rows
/// instead of being derived from the maintained `sum_v`.
///
/// The view has to be validated: a value without a type counts as `false`.
fn avg_needs_source_rows(view: &SumCountView) -> bool {
    view.average
        && averages_double_rows(
            &view.source.schema,
            view.value_expr.as_deref(),
            view.value_column.as_deref(),
        )
}

/// Whether an AVG over this value averages DOUBLE rows, like a plain `SELECT`,
/// instead of dividing a sum by a count.
///
/// Only 64-bit integers do: their sum can overflow and skips the rounding of
/// each row.  Narrower integers, floats and decimals divide their sum in every
/// path, because the incremental refresh does, and a rebuild has to give the
/// same value.  `sum_v` cannot tell them apart: it is 64 bits wide for every
/// integer.
fn averages_double_rows(
    source_schema: &Schema,
    value_expr: Option<&str>,
    value_column: Option<&str>,
) -> bool {
    let value_type = match (value_expr, value_column) {
        (Some(expression), _) => {
            expression_type(source_schema, expression).map(|(data_type, _)| data_type)
        }
        (None, Some(column)) => field_type(source_schema, column),
        (None, None) => return false,
    };
    matches!(value_type, Ok(DataType::Int64 | DataType::UInt64))
}

/// The AVG of a group aggregated from its source rows.  `double_rows` is the
/// answer of [`averages_double_rows`]; other values divide `sum_expr`.
fn avg_from_rows_expression(
    mv_schema: &Schema,
    value: Option<&str>,
    double_rows: bool,
    aggregate_filter: &str,
    sum_expr: &str,
    nonnull_expr: &str,
) -> String {
    match value {
        Some(value) if double_rows => {
            format!("avg(cast({value} as double)){aggregate_filter}")
        }
        _ => sum_count_avg_expression(mv_schema, sum_expr, nonnull_expr),
    }
}

/// The dividend of an AVG over rows that still carry retraction markers.
/// 64-bit integers are rounded to DOUBLE like in a plain `SELECT`, then added
/// as decimals: a DOUBLE sum could lose small rows when a large one is deleted.
/// Other types divide `sum_expr`.
fn signed_avg_dividend(
    view: &SumCountView,
    alias: &str,
    value: Option<&str>,
    aggregate_filter: &str,
    sum_expr: &str,
) -> String {
    match value {
        Some(value) if avg_needs_source_rows(view) => {
            let retract = source_retract_condition(alias, change_column(&view.source));
            // DataFusion ignores casts in column names, so the shape has to
            // differ from the signed `sum_v` expression.
            format!(
                "sum(cast(cast({value} as double) as decimal(38,0)) * case when {retract} then -1 else 1 end){aggregate_filter}"
            )
        }
        _ => sum_expr.to_string(),
    }
}

/// The SQL type name of a decimal accumulator.
fn decimal_sum_sql_type(data_type: &DataType) -> Option<String> {
    match data_type {
        DataType::Decimal128(precision, scale) => {
            Some(format!("decimal({precision},{scale})"))
        }
        DataType::Decimal256(precision, scale) => {
            Some(format!("decimal({precision},{scale})"))
        }
        _ => None,
    }
}

/// The SUM expression of a SumCountView.  A decimal AVG accumulates in
/// DataFusion's widened AVG sum type (up to Decimal256), so cast each row
/// before summing and cast the final result to the materialized sum_v type.
fn sum_count_sum_sql(
    view: &SumCountView,
    value: Option<&str>,
    aggregate_filter: &str,
) -> String {
    let Some(value) = value else {
        return "sum(0)".to_string();
    };
    if view.average
        && let Ok(field) = view.mv.schema.field_with_name(IVM_SUM_COLUMN)
        && let Some(sql_type) = decimal_sum_sql_type(field.data_type())
    {
        return format!(
            "cast(sum(cast({value} as {sql_type})){aggregate_filter} as {sql_type})"
        );
    }
    format!("sum({value}){aggregate_filter}")
}

/// The row value expression for signed delta sums; decimal AVG casts each
/// row to the widened accumulator type first.
fn sum_count_sum_value_sql(view: &SumCountView, value: Option<&str>) -> Option<String> {
    let value = value?;
    if view.average
        && let Ok(field) = view.mv.schema.field_with_name(IVM_SUM_COLUMN)
        && let Some(sql_type) = decimal_sum_sql_type(field.data_type())
    {
        return Some(format!("cast({value} as {sql_type})"));
    }
    Some(value.to_string())
}

/// The schema of a `SUM`/`COUNT` (`average` adds the AVG column) view given
/// the summed type.
fn sum_count_schema_for(
    mut fields: Vec<arrow_schema::FieldRef>,
    sum_type: DataType,
    average_type: Option<DataType>,
) -> Result<SchemaRef> {
    // An all-NULL group sums to NULL.
    fields.push(Arc::new(Field::new(IVM_SUM_COLUMN, sum_type, true)));
    fields.push(Arc::new(Field::new(
        IVM_COUNT_COLUMN,
        DataType::Int64,
        false,
    )));
    fields.push(Arc::new(Field::new(
        IVM_NONNULL_COUNT_COLUMN,
        DataType::Int64,
        false,
    )));
    if let Some(average_type) = average_type {
        fields.push(Arc::new(Field::new(IVM_AVG_COLUMN, average_type, true)));
    }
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

/// The schema of an `AVG` materialized view: the sum/count machinery columns
/// (`sum_v`, `count_v`, the non-NULL count) plus the average
/// ([`IVM_AVG_COLUMN`]).
pub fn avg_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
) -> Result<SchemaRef> {
    let value_type = field_type(source_schema, value_column)?;
    let average_type = avg_result_type(&value_type)?;
    let sum_type = avg_sum_data_type(&value_type)?;
    sum_count_schema_for(
        key_fields(source_schema, group_keys)?,
        sum_type,
        Some(average_type),
    )
}

/// The schema of a value-count state table, deriving the key and value types
/// from the source schema.
pub fn value_count_state_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
) -> Result<SchemaRef> {
    let value_field = source_schema.field_with_name(value_column)?;
    value_count_state_with_value(
        source_schema,
        group_keys,
        &[],
        value_field.data_type().clone(),
        value_field.is_nullable(),
    )
}

/// The value-count state schema of a view with group expressions and an
/// optional value column/expression.
pub fn value_count_groups_state_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
) -> Result<SchemaRef> {
    let (value_type, value_nullable) = match (value_expr, value_column) {
        (Some(expression), _) => expression_type(source_schema, expression)?,
        (None, Some(column)) => {
            let field = source_schema.field_with_name(column)?;
            (field.data_type().clone(), field.is_nullable())
        }
        (None, None) => {
            return Err(report!("the value-count view has no value"));
        }
    };
    value_count_state_with_value(
        source_schema,
        group_keys,
        group_exprs,
        value_type,
        value_nullable,
    )
}

/// The value-count state schema of a view whose value is a rendered
/// expression (`MIN(v * 2)`).
pub fn value_count_state_expr_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_expr: &str,
) -> Result<SchemaRef> {
    let (data_type, nullable) = expression_type(source_schema, value_expr)?;
    value_count_state_with_value(source_schema, group_keys, &[], data_type, nullable)
}

/// The value-count state schema given the value type.
fn value_count_state_with_value(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_type: DataType,
    value_nullable: bool,
) -> Result<SchemaRef> {
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    fields.push(Arc::new(Field::new(
        IVM_VALUE_COLUMN,
        value_type,
        value_nullable,
    )));
    fields.push(Arc::new(Field::new(
        IVM_VALUE_COUNT_COLUMN,
        DataType::Int64,
        false,
    )));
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

/// The schema of a value-count materialized view for a distinct aggregate.
pub fn value_count_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
    result: ValueResultKind,
) -> Result<SchemaRef> {
    // MIN/MAX over an all-NULL group is NULL; DISTINCT SUM is NULL when the
    // group has no distinct value.
    let (value_type, value_nullable) = match result {
        ValueResultKind::Min | ValueResultKind::Max => {
            (field_type(source_schema, value_column)?, true)
        }
        ValueResultKind::DistinctCount => (DataType::Int64, false),
        ValueResultKind::DistinctSum => (
            sum_result_type(&field_type(source_schema, value_column)?)?,
            true,
        ),
    };
    value_count_mv_with_value(source_schema, group_keys, &[], value_type, value_nullable)
}

/// The value-count materialized view schema given the value type and group
/// expressions.
fn value_count_mv_with_value(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_type: DataType,
    value_nullable: bool,
) -> Result<SchemaRef> {
    let mut fields = group_key_fields(source_schema, group_keys, group_exprs)?;
    fields.push(Arc::new(Field::new(
        IVM_VALUE_COLUMN,
        value_type,
        value_nullable,
    )));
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

/// The schema of a [`MinMaxView`] materialized view, deriving the types from
/// the source schema.
pub fn min_max_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
    kind: MinMaxKind,
) -> Result<SchemaRef> {
    value_count_mv_schema_for(source_schema, group_keys, value_column, kind.into())
}

/// The schema of a [`MinMaxView`] materialized view whose value is a rendered
/// expression.
pub fn min_max_expr_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_expr: &str,
    kind: MinMaxKind,
) -> Result<SchemaRef> {
    let _ = kind;
    let (value_type, _) = expression_type(source_schema, value_expr)?;
    value_count_mv_with_value(source_schema, group_keys, &[], value_type, true)
}

/// The schema of a [`MinMaxView`] materialized view with group expressions and
/// an optional value column/expression.
pub fn min_max_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: Option<&str>,
    value_expr: Option<&str>,
    kind: MinMaxKind,
) -> Result<SchemaRef> {
    let (value_type, value_nullable) = match (value_expr, value_column) {
        (Some(expression), _) => {
            let (data_type, _) = expression_type(source_schema, expression)?;
            (data_type, true)
        }
        (None, Some(column)) => {
            let field = source_schema.field_with_name(column)?;
            (field.data_type().clone(), true)
        }
        (None, None) => {
            return Err(report!("the min/max view has no value"));
        }
    };
    let _ = kind;
    value_count_mv_with_value(
        source_schema,
        group_keys,
        group_exprs,
        value_type,
        value_nullable,
    )
}

/// The schema of a [`DistinctAggView`] materialized view with group
/// expressions.
pub fn distinct_agg_groups_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    group_exprs: &[String],
    value_column: &str,
    kind: DistinctAggKind,
) -> Result<SchemaRef> {
    // A distinct count is an integer, a distinct sum keeps the numeric type.
    let (value_type, value_nullable) = match kind {
        DistinctAggKind::Count => (DataType::Int64, false),
        DistinctAggKind::Sum => (
            sum_result_type(&field_type(source_schema, value_column)?)?,
            true,
        ),
    };
    value_count_mv_with_value(
        source_schema,
        group_keys,
        group_exprs,
        value_type,
        value_nullable,
    )
}

/// The schema of a [`DistinctAggView`] materialized view, deriving the types
/// from the source schema.
pub fn distinct_agg_mv_schema_for(
    source_schema: &Schema,
    group_keys: &[String],
    value_column: &str,
    kind: DistinctAggKind,
) -> Result<SchemaRef> {
    value_count_mv_schema_for(source_schema, group_keys, value_column, kind.into())
}

/// The rendered value of a value-count view: a quoted column or a stored
/// expression.
/// The recompute SQL of a global `MIN`/`MAX`/`DISTINCT` view: one row over
/// the whole current source.
fn value_count_global_sql(view: &ValueCountView<'_>, epoch: i64) -> String {
    let value = value_count_value_sql(view);
    let aggregate = match view.agg {
        ValueAgg::Min => format!("min({value})"),
        ValueAgg::Max => format!("max({value})"),
        ValueAgg::DistinctCount => format!("count(distinct {value})"),
        ValueAgg::DistinctSum => format!("sum(distinct {value})"),
    };
    let src_where = format!(
        "{}{}",
        source_delete_filter("src", change_column(view.source)),
        filter_clause(view.filter),
    );
    let row = format!(
        "select {aggregate} as {}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
         from src where {src_where}",
        quote_ident(IVM_VALUE_COLUMN),
    );
    match view.having {
        Some(having) => format!("select * from ({row}) t where {having}"),
        None => row,
    }
}

fn value_count_value_sql(view: &ValueCountView<'_>) -> String {
    view.value_expr
        .map(str::to_string)
        .unwrap_or_else(|| quote_ident(view.value_column.unwrap_or_default()))
}

/// The value type of a value-count view: the source column type or the
/// planned expression type.
fn value_count_value_type(view: &ValueCountView<'_>) -> Result<DataType> {
    match (view.value_expr, view.value_column) {
        (Some(expression), _) => Ok(expression_type(&view.source.schema, expression)?.0),
        (None, Some(column)) => field_type(&view.source.schema, column),
        (None, None) => Err(report!("value-count view {} has no value", view.view_id)),
    }
}

/// The rendered SQL of the summed value of a `SUM`/`COUNT` view: a quoted
/// column or a stored expression.
fn sum_count_value_sql(view: &SumCountView) -> Option<String> {
    match (&view.value_expr, &view.value_column) {
        (Some(expression), _) => Some(expression.clone()),
        (None, Some(column)) => Some(quote_ident(column)),
        (None, None) => None,
    }
}

/// Validate a `SUM`/`COUNT` view: the group keys, the value/count columns and
/// the `HAVING` predicate.
fn validate_sum_count_view(view: &SumCountView) -> Result<()> {
    // An empty key list is a global aggregate over the whole source.
    if view.group_exprs.is_empty() && !view.group_keys.is_empty() {
        validate_group_keys(&view.source, &view.group_keys, &view.view_id)?;
    }
    group_key_fields(&view.source.schema, &view.group_keys, &view.group_exprs)?;
    validate_having(&view.view_id, &view.mv.schema, view.having.as_deref())?;
    if let Some(value_expr) = &view.value_expr {
        if view.value_column.is_some() {
            return Err(report!(
                "SUM/COUNT view {}: a value column and a value expression are mutually exclusive",
                view.view_id
            ));
        }
        if view.count_column.is_some() {
            return Err(report!(
                "SUM/COUNT view {}: COUNT(column) cannot be combined with an aggregated expression",
                view.view_id
            ));
        }
        let (data_type, _) = expression_type(&view.source.schema, value_expr)?;
        sum_result_type(&data_type)?;
        if view.average {
            avg_result_type(&data_type)?;
        }
    } else if let Some(value_column) = &view.value_column {
        sum_result_type(&field_type(&view.source.schema, value_column)?)?;
    }
    if let Some(aggregate_filter) = &view.aggregate_filter {
        let context = refresh_session();
        parse_filter(&context, &view.source.schema, aggregate_filter)?;
    }
    if let Some(count_column) = &view.count_column {
        field_type(&view.source.schema, count_column)?;
        if let Some(value_column) = &view.value_column
            && value_column != count_column
        {
            return Err(report!(
                "SUM/COUNT view {}: SUM and COUNT must use the same value column",
                view.view_id
            ));
        }
    }
    if view.average && view.value_expr.is_none() {
        let value_column = view
            .value_column
            .as_deref()
            .ok_or_else(|| report!("AVG view {} needs a value column", view.view_id))?;
        avg_result_type(&field_type(&view.source.schema, value_column)?)?;
    }
    Ok(())
}

/// SQL for one `SUM`/`COUNT` refresh window: a `delete` part (the previous
/// accumulator of changed groups) unioned with an `insert` part (the new
/// accumulator). Keys already written for this epoch are skipped.
///
/// `recompute` re-aggregates the affected groups from `src` instead of adding
/// the delta to the previous accumulator.
fn sum_count_refresh_sql(
    view: &SumCountView,
    keyed: bool,
    epoch: i64,
    changelog: bool,
    active_keyed: bool,
    recompute: bool,
) -> String {
    let keys = quoted_list(&view.group_keys);
    let aggregate_filter = view
        .aggregate_filter
        .as_deref()
        .map(|filter| format!(" filter (where {filter})"))
        .unwrap_or_default();
    let value = sum_count_value_sql(view);
    let sum_expr = sum_count_sum_sql(view, value.as_deref(), &aggregate_filter);
    let sum_value = sum_count_sum_value_sql(view, value.as_deref());
    let nonnull_expr = match view
        .count_column
        .as_deref()
        .map(quote_ident)
        .or_else(|| value.clone())
    {
        Some(value) => format!("count({value}){aggregate_filter}"),
        None => "count(1)".to_string(),
    };
    if recompute {
        // The HAVING predicate may have kept groups out of the MV, and some
        // AVGs cannot be derived from `sum_v`, so the delta alone cannot
        // produce the new values: recompute the affected groups from the
        // (pruned) current source.
        let having = view.having.as_deref().unwrap_or("true");
        let (group_sum, group_count, group_nonnull) = if keyed {
            (
                sum_expr.clone(),
                "count(1)".to_string(),
                nonnull_expr.clone(),
            )
        } else {
            let (signed_sum, signed_count, signed_nonnull) = signed_delta_exprs(
                SOURCE_ALIAS,
                sum_value.as_deref(),
                view.count_column.as_deref(),
                view.aggregate_filter.as_deref(),
                change_column(&view.source),
            );
            (signed_sum, signed_count, signed_nonnull)
        };
        let group_avg = if keyed {
            avg_from_rows_expression(
                &view.mv.schema,
                value.as_deref(),
                avg_needs_source_rows(view),
                &aggregate_filter,
                &group_sum,
                &group_nonnull,
            )
        } else {
            sum_count_avg_expression(
                &view.mv.schema,
                &signed_avg_dividend(
                    view,
                    SOURCE_ALIAS,
                    value.as_deref(),
                    &aggregate_filter,
                    &group_sum,
                ),
                &group_nonnull,
            )
        };
        let affected_match =
            key_join_condition_null_safe(SOURCE_ALIAS, "a", &view.group_keys);
        let src_from = if keyed {
            format!(
                "src {SOURCE_ALIAS} where {}{} and exists (select 1 from affected a where {affected_match})",
                source_delete_filter(SOURCE_ALIAS, change_column(&view.source)),
                filter_clause(view.filter.as_deref()),
            )
        } else {
            // Append-only changelogs keep their markers; the signed
            // aggregation above turns them into retractions.
            let plain_where = filter_where(view.filter.as_deref());
            let prefix = if plain_where.is_empty() {
                " where true".to_string()
            } else {
                plain_where
            };
            format!(
                "src {SOURCE_ALIAS}{prefix} and exists (select 1 from affected a where {affected_match})"
            )
        };
        let active_match =
            key_join_condition_null_safe("a", STORED_ALIAS, &view.group_keys);
        let already_match =
            key_join_condition_null_safe("a", RECOMPUTED_ALIAS, &view.group_keys);
        let avg = quote_ident(IVM_AVG_COLUMN);
        let avg_group = if view.average {
            format!(", {group_avg} as {avg}")
        } else {
            String::new()
        };
        let avg_col = if view.average {
            format!(", {avg}")
        } else {
            String::new()
        };
        let sql = format!(
            "with affected as ({affected}), \
             group_now as (select {keys}, {group_sum} as sum_v, {group_count} as count_v, \
                                  {group_nonnull} as {nonnull_c}{avg_group} \
                           from {src_from} group by {keys}), \
             already as (select distinct {keys} from mv where \"rowKinds\" = 'insert' and \"__ivm_epoch\" = {epoch}), \
             active as (select * from mv where \"rowKinds\" = 'insert' and \"__ivm_epoch\" <> {epoch}), \
             deletes as (select {keys}, sum_v, count_v, {nonnull_c}{avg_col}, 'delete' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                         from active {STORED_ALIAS} \
                         where exists (select 1 from affected a where {active_match})), \
             inserts as (select {keys}, sum_v, count_v, {nonnull_c}{avg_col}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                         from group_now {RECOMPUTED_ALIAS} \
                         where count_v > 0 and ({having}) \
                           and not exists (select 1 from already a where {already_match})) \
             select * from deletes union all select * from inserts \
             order by {order}, \"rowKinds\"",
            affected = affected_groups_sql(
                &view.source,
                &view.group_keys,
                keyed,
                view.filter.as_deref(),
                changelog,
            ),
            nonnull_c = quote_ident(IVM_NONNULL_COUNT_COLUMN),
            order = quoted_list(&refresh_order_columns(&view.mv, &view.group_keys)),
        );
        return sql;
    }
    let delta_filter = format!(
        "{}{}",
        source_delete_filter("delta", change_column(&view.source)),
        filter_clause(view.filter.as_deref()),
    );
    let old_filter = format!(
        "{}{}",
        source_delete_filter(OLD_SOURCE_ALIAS, change_column(&view.source)),
        filter_clause(view.filter.as_deref()),
    );
    let plain_where = filter_where(view.filter.as_deref());
    let pk_match = key_join_condition(OLD_SOURCE_ALIAS, "p", &view.source.primary_keys);
    let coalesced_keys = view
        .group_keys
        .iter()
        .map(|key| format!("coalesce(n.{q}, o.{q}) as {q}", q = quote_ident(key)))
        .collect::<Vec<_>>()
        .join(", ");
    let agg_match = key_join_condition_null_safe("n", "o", &view.group_keys);
    // Computed columns start with `__ivm_`, because a group key may be named
    // `dsum`.
    let delta_part = if changelog {
        // The source is an internal view: its delta files carry the old
        // (delete) and new (insert) versions, so the old groups come from the
        // delta itself and no before-state read is needed.
        let kinds = quote_ident(IVM_ROW_KINDS_COLUMN);
        format!(
            "delta_ins as (select * from delta where {kinds} = 'insert'{ins_filter}), \
             delta_del as (select * from delta where {kinds} = 'delete'{del_filter}), \
             new_agg as (select {keys}, {sum_expr} as __ivm_dsum, count(1) as __ivm_dcount, \
                                {nonnull_expr} as __ivm_dnonnull \
                         from delta_ins group by {keys}), \
             old_agg as (select {keys}, {sum_expr} as __ivm_osum, count(1) as __ivm_ocount, \
                                {nonnull_expr} as __ivm_ononnull \
                         from delta_del group by {keys})",
            ins_filter = filter_clause(view.filter.as_deref()),
            del_filter = filter_clause(view.filter.as_deref()),
        )
    } else if keyed {
        // The delta is merged per primary key, so only the surviving version
        // contributes; the previous value is retracted through the as-of read.
        format!(
            "new_agg as (select {keys}, {sum_expr} as __ivm_dsum, count(1) as __ivm_dcount, \
                            {nonnull_expr} as __ivm_dnonnull \
                     from delta where {delta_filter} group by {keys})"
        )
    } else {
        // Without a merge key the delta keeps every marker, so retractions
        // (`delete`) subtract their contribution.
        let (signed_sum, signed_count, signed_nonnull) = signed_delta_exprs(
            "delta",
            sum_value.as_deref(),
            view.count_column.as_deref(),
            view.aggregate_filter.as_deref(),
            change_column(&view.source),
        );
        format!(
            "new_agg as (select {keys}, {signed_sum} as __ivm_dsum, {signed_count} as __ivm_dcount, \
                            {signed_nonnull} as __ivm_dnonnull \
                     from delta{plain_where} group by {keys})"
        )
    };
    let d2 = if changelog {
        format!(
            "raw as (select {coalesced_keys}, n.__ivm_dsum as __ivm_new_sum, o.__ivm_osum as __ivm_old_sum, \
                            n.__ivm_dcount as __ivm_new_count, o.__ivm_ocount as __ivm_old_count, \
                            n.__ivm_dnonnull as __ivm_new_nonnull, o.__ivm_ononnull as __ivm_old_nonnull \
                     from new_agg n full join old_agg o on {agg_match}), \
             d2 as (select {keys}, \
                           coalesce(__ivm_new_sum - __ivm_old_sum, __ivm_new_sum, -__ivm_old_sum) as __ivm_dsum, \
                           coalesce(__ivm_new_count - __ivm_old_count, __ivm_new_count, -__ivm_old_count) as __ivm_dcount, \
                           coalesce(__ivm_new_nonnull - __ivm_old_nonnull, __ivm_new_nonnull, -__ivm_old_nonnull) as __ivm_dnonnull \
                    from raw \
                    where coalesce(__ivm_new_sum - __ivm_old_sum, __ivm_new_sum, -__ivm_old_sum) <> 0 \
                       or coalesce(__ivm_new_count - __ivm_old_count, __ivm_new_count, -__ivm_old_count) <> 0 \
                       or coalesce(__ivm_new_nonnull - __ivm_old_nonnull, __ivm_new_nonnull, -__ivm_old_nonnull) <> 0)"
        )
    } else if keyed {
        format!(
            "old_changed as (select {OLD_SOURCE_ALIAS}.* from old {OLD_SOURCE_ALIAS} where {old_filter} \
                            and exists (select 1 from delta_pks p where {pk_match})), \
             old_agg as (select {keys}, {sum_expr} as __ivm_osum, count(1) as __ivm_ocount, \
                                 {nonnull_expr} as __ivm_ononnull \
                         from old_changed group by {keys}), \
             raw as (select {coalesced_keys}, n.__ivm_dsum as __ivm_new_sum, o.__ivm_osum as __ivm_old_sum, \
                            n.__ivm_dcount as __ivm_new_count, o.__ivm_ocount as __ivm_old_count, \
                            n.__ivm_dnonnull as __ivm_new_nonnull, o.__ivm_ononnull as __ivm_old_nonnull \
                     from new_agg n full join old_agg o on {agg_match}), \
             d2 as (select {keys}, \
                           coalesce(__ivm_new_sum - __ivm_old_sum, __ivm_new_sum, -__ivm_old_sum) as __ivm_dsum, \
                           coalesce(__ivm_new_count - __ivm_old_count, __ivm_new_count, -__ivm_old_count) as __ivm_dcount, \
                           coalesce(__ivm_new_nonnull - __ivm_old_nonnull, __ivm_new_nonnull, -__ivm_old_nonnull) as __ivm_dnonnull \
                    from raw \
                    where coalesce(__ivm_new_sum - __ivm_old_sum, __ivm_new_sum, -__ivm_old_sum) <> 0 \
                       or coalesce(__ivm_new_count - __ivm_old_count, __ivm_new_count, -__ivm_old_count) <> 0 \
                       or coalesce(__ivm_new_nonnull - __ivm_old_nonnull, __ivm_new_nonnull, -__ivm_old_nonnull) <> 0)"
        )
    } else {
        format!(
            "d2 as (select {keys}, __ivm_dsum, __ivm_dcount, __ivm_dnonnull from new_agg \
                    where __ivm_dsum <> 0 or __ivm_dcount <> 0 or __ivm_dnonnull <> 0)"
        )
    };
    let active_match = key_join_condition_null_safe("s", "d2", &view.group_keys);
    let coalesced_keys = view
        .group_keys
        .iter()
        .map(|key| format!("coalesce(s.{q}, d2.{q}) as {q}", q = quote_ident(key)))
        .collect::<Vec<_>>()
        .join(", ");
    let already_match = view
        .group_keys
        .iter()
        .map(|key| format!("(a.{q} IS NOT DISTINCT FROM {q})", q = quote_ident(key)))
        .collect::<Vec<_>>()
        .join(" and ");
    let avg = quote_ident(IVM_AVG_COLUMN);
    let avg_new = if view.average {
        format!(
            ", {} as {avg}",
            sum_count_avg_expression(
                &view.mv.schema,
                "coalesce(sum_v + __ivm_dsum, sum_v, __ivm_dsum)",
                "__ivm_n_nonnull",
            )
        )
    } else {
        String::new()
    };
    let avg_delete = if view.average {
        format!(
            ", {} as {avg}",
            sum_count_avg_expression(&view.mv.schema, "sum_v", "__ivm_s_nonnull")
        )
    } else {
        String::new()
    };
    let avg_col = if view.average {
        format!(", {avg}")
    } else {
        String::new()
    };
    let active_source = if active_keyed { "active_input" } else { "mv" };
    format!(
        "with delta_pks as (select distinct {pks} from delta), \
         {delta_part}, {d2}, \
         already as (select distinct {keys} from mv where \"rowKinds\" = 'insert' and \"__ivm_epoch\" = {epoch}), \
         active as (select * from {active_source} where \"rowKinds\" = 'insert' and \"__ivm_epoch\" <> {epoch}), \
         merged as (select {coalesced_keys}, s.sum_v, s.count_v, s.{nonnull_c} as __ivm_s_nonnull, \
                           s.\"__ivm_epoch\" as __ivm_s_epoch, d2.__ivm_dsum, d2.__ivm_dcount, d2.__ivm_dnonnull, \
                           coalesce(s.{nonnull_c} + d2.__ivm_dnonnull, s.{nonnull_c}, d2.__ivm_dnonnull) as __ivm_n_nonnull \
                    from active s full join d2 on {active_match}), \
         new_values as (select {keys}, \
                               case when __ivm_n_nonnull > 0 then coalesce(sum_v + __ivm_dsum, sum_v, __ivm_dsum) else null end as sum_v, \
                               coalesce(count_v + __ivm_dcount, count_v, __ivm_dcount) as count_v, \
                               __ivm_n_nonnull as {nonnull_c}{avg_new} \
                        from merged where __ivm_dcount is not null), \
         deletes as (select {keys}, sum_v, count_v, __ivm_s_nonnull as {nonnull_c}{avg_delete}, 'delete' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                     from merged where __ivm_s_epoch is not null and __ivm_dcount is not null), \
         inserts as (select {keys}, sum_v, count_v, {nonnull_c}{avg_col}, \
                            'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                     from new_values \
                     where count_v > 0 \
                       and not exists (select 1 from already a where {already_match})) \
         select * from deletes union all select * from inserts \
         order by {order}, \"rowKinds\"",
        pks = quoted_list(&view.source.primary_keys),
        nonnull_c = quote_ident(IVM_NONNULL_COUNT_COLUMN),
        order = quoted_list(&refresh_order_columns(&view.mv, &view.group_keys)),
        active_source = active_source,
    )
}

/// SQL for a full `SUM`/`COUNT` rebuild.
fn sum_count_rebuild_sql(view: &SumCountView, keyed: bool, epoch: i64) -> String {
    let aggregate_filter = view
        .aggregate_filter
        .as_deref()
        .map(|filter| format!(" filter (where {filter})"))
        .unwrap_or_default();
    if !keyed {
        // Append-only CDC sources keep every marker in `src`, so the rebuild
        // aggregates them with their sign and keeps the net-positive groups.
        let key_select = key_select(&view.group_keys);
        let group_by = group_by_clause(&view.group_keys);
        let value = sum_count_value_sql(view);
        let sum_value = sum_count_sum_value_sql(view, value.as_deref());
        let (signed_sum, signed_count, signed_nonnull) = signed_delta_exprs(
            "src",
            sum_value.as_deref(),
            view.count_column.as_deref(),
            view.aggregate_filter.as_deref(),
            change_column(&view.source),
        );
        let plain_where = filter_where(view.filter.as_deref());
        let avg = quote_ident(IVM_AVG_COLUMN);
        let (avg_sum, avg_rebuild) = if view.average {
            (
                format!(
                    ", {} as __ivm_avg_sum",
                    signed_avg_dividend(
                        view,
                        "src",
                        value.as_deref(),
                        &aggregate_filter,
                        &signed_sum
                    )
                ),
                format!(
                    ", {} as {avg}",
                    sum_count_avg_expression(
                        &view.mv.schema,
                        "__ivm_avg_sum",
                        "__ivm_nonnull"
                    )
                ),
            )
        } else {
            (String::new(), String::new())
        };
        // Prefixed aliases, because a group key may be named `dsum`.
        let rebuild = format!(
            "select {key_select}case when __ivm_nonnull > 0 then __ivm_sum else null end as {}, \
                    __ivm_count as {}, __ivm_nonnull as {}{avg_rebuild}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
             from (select {key_select}{signed_sum} as __ivm_sum, \
                          {signed_count} as __ivm_count, {signed_nonnull} as __ivm_nonnull{avg_sum} \
                   from src{plain_where}{group_by}) \
             where __ivm_count > 0",
            quote_ident(IVM_SUM_COLUMN),
            quote_ident(IVM_COUNT_COLUMN),
            quote_ident(IVM_NONNULL_COUNT_COLUMN),
        );
        return match &view.having {
            Some(having) => format!("select * from ({rebuild}) t where {having}"),
            None => rebuild,
        };
    }
    let key_select = key_select(&view.group_keys);
    let group_by = group_by_clause(&view.group_keys);
    let value = sum_count_value_sql(view);
    let sum_expr = sum_count_sum_sql(view, value.as_deref(), &aggregate_filter);
    let nonnull_expr = match view
        .count_column
        .as_deref()
        .map(quote_ident)
        .or_else(|| value.clone())
    {
        Some(value) => format!("count({value}){aggregate_filter}"),
        None => "count(1)".to_string(),
    };
    let src_where = format!(
        "{}{}",
        source_delete_filter("src", change_column(&view.source)),
        filter_clause(view.filter.as_deref()),
    );
    let avg = quote_ident(IVM_AVG_COLUMN);
    let avg_rebuild = if view.average {
        format!(
            ", {} as {avg}",
            avg_from_rows_expression(
                &view.mv.schema,
                value.as_deref(),
                avg_needs_source_rows(view),
                &aggregate_filter,
                &sum_expr,
                &nonnull_expr,
            )
        )
    } else {
        String::new()
    };
    let rebuild = format!(
        "select {key_select}{sum_expr} as {}, count(1) as {}, {nonnull_expr} as {}{avg_rebuild}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
         from src where {src_where}{group_by}",
        quote_ident(IVM_SUM_COLUMN),
        quote_ident(IVM_COUNT_COLUMN),
        quote_ident(IVM_NONNULL_COUNT_COLUMN),
    );
    match &view.having {
        Some(having) => format!("select * from ({rebuild}) t where {having}"),
        None => rebuild,
    }
}

/// Whether a `SUM`/`COUNT` view with `HAVING` can keep all groups in an
/// auxiliary accumulator state.  The state has the same key/schema layout as
/// the MV, so the existing keyed accumulator refresh can update it without
/// scanning the source or MV.
///
/// The accumulator contract is deliberately narrower than the affected-group
/// recomputation path:
/// - only exact sum types (signed integers and decimals) are admitted;
///   floating-point subtraction can round a delta away, and unsigned integers
///   have no SQL unary minus for the retraction expression;
/// - group-key names must not be one of `RESERVED_ALIASES`, the former
///   accumulator CTE aliases (`dsum`, `dcount`, ...).
///
/// Views outside this contract, and the AVGs of [`avg_needs_source_rows`],
/// fall back to affected-group recomputation, which re-aggregates the current
/// source rows in the declared SQL type.
fn sum_count_having_state_eligible(view: &SumCountView) -> bool {
    if view.having.is_none()
        || view.group_keys.is_empty()
        || !view.group_exprs.is_empty()
        || view.source.primary_keys.is_empty()
        || view.mv.primary_keys != view.group_keys
        || !view.mv.range_partition_columns.is_empty()
    {
        return false;
    }
    let Ok(sum_field) = view.mv.schema.field_with_name(IVM_SUM_COLUMN) else {
        return false;
    };
    let exact_type = matches!(
        sum_field.data_type(),
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    );
    if !exact_type {
        return false;
    }
    // The aliases of `sum_count_refresh_sql` start with `__ivm_` now and cannot
    // meet these names. The list stays, because existing views grouped by one
    // of them have no accumulator state and would need a rebuild.
    const RESERVED_ALIASES: &[&str] = &[
        "dsum",
        "dcount",
        "dnonnull",
        "osum",
        "ocount",
        "ononnull",
        "delta_ins",
        "delta_del",
        "sum_v",
        "count_v",
        "n_nonnull",
        "s_epoch",
        "s_nonnull",
        "new_sum",
        "old_sum",
        "new_count",
        "old_count",
        "new_nonnull",
        "old_nonnull",
        "new_agg",
        "old_agg",
        "delta_pks",
        "old_changed",
        "raw",
        "d2",
        "merged",
        "new_values",
        "active",
        "already",
        "deletes",
        "inserts",
        "src",
        "mv",
        "delta",
        "old",
    ];
    !view.group_keys.iter().any(|key| {
        RESERVED_ALIASES
            .iter()
            .any(|alias| key.eq_ignore_ascii_case(alias))
    })
}

/// MV-side SQL for a `HAVING` sum/count refresh driven by the all-groups
/// accumulator state.  `mv` holds the affected current MV rows, `state_now`
/// the updated accumulator rows of the same groups, and `affected` the group
/// keys touched by the window.
fn sum_count_having_mv_sql(view: &SumCountView, epoch: i64) -> String {
    let keys = quoted_list(&view.group_keys);
    let columns = view
        .mv
        .schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| name != IVM_ROW_KINDS_COLUMN && name != IVM_EPOCH_COLUMN)
        .map(|name| quote_ident(&name))
        .collect::<Vec<_>>()
        .join(", ");
    let having = view.having.as_deref().unwrap_or("true");
    let active_match = key_join_condition_null_safe("a", STORED_ALIAS, &view.group_keys);
    let already_match =
        key_join_condition_null_safe("a", RECOMPUTED_ALIAS, &view.group_keys);
    format!(
        "with active as (select * from mv \
                          where \"rowKinds\" = 'insert' and \"__ivm_epoch\" <> {epoch}), \
         already as (select distinct {keys} from mv \
                     where \"rowKinds\" = 'insert' and \"__ivm_epoch\" = {epoch}), \
         deletes as (select {columns}, 'delete' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                     from active {STORED_ALIAS} \
                     where exists (select 1 from affected a where {active_match})), \
         inserts as (select {columns}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                     from state_now {RECOMPUTED_ALIAS} \
                     where \"rowKinds\" = 'insert' and {count} > 0 and ({having}) \
                       and not exists (select 1 from already a where {already_match})) \
         select * from deletes union all select * from inserts \
         order by {order}, \"rowKinds\"",
        count = quote_ident(IVM_COUNT_COLUMN),
        order = quoted_list(&refresh_order_columns(&view.mv, &view.group_keys)),
    )
}

/// The CTE chain of one value-count refresh window. It defines `counts`
/// (`(group, value) -> __ivm_dcount`), `state_del` / `state_ins` (the state rows to
/// write) and `merged` (the post-window state with `__ivm_n_count`).
fn value_count_refresh_cte(
    view: &ValueCountView<'_>,
    keyed: bool,
    epoch: i64,
    active_keyed: bool,
) -> String {
    let keys = quoted_list(view.group_keys);
    let source_value = value_count_value_sql(view);
    let state_value = quote_ident(IVM_VALUE_COLUMN);
    let delta_filter = format!(
        "{}{}",
        source_delete_filter("delta", change_column(view.source)),
        filter_clause(view.filter),
    );
    let old_filter = format!(
        "{}{}",
        source_delete_filter(OLD_SOURCE_ALIAS, change_column(view.source)),
        filter_clause(view.filter),
    );
    let plain_where = filter_where(view.filter);
    let pk_match = key_join_condition(OLD_SOURCE_ALIAS, "p", &view.source.primary_keys);
    let new_select = format!("{keys}, {source_value} as {state_value}");
    let new_group = format!("{keys}, {source_value}");
    let state_value_keys = view
        .group_keys
        .iter()
        .cloned()
        .chain(std::iter::once(IVM_VALUE_COLUMN.to_string()))
        .collect::<Vec<_>>();
    let state_list = quoted_list(&state_value_keys);
    let counts = if keyed {
        let agg_match = key_join_condition_null_safe("n", "o", &state_value_keys);
        let coalesced = state_value_keys
            .iter()
            .map(|key| format!("coalesce(n.{q}, o.{q}) as {q}", q = quote_ident(key)))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "delta_pks as (select distinct {pks} from delta), \
             old_changed as (select {OLD_SOURCE_ALIAS}.* from old {OLD_SOURCE_ALIAS} where {old_filter} \
                             and exists (select 1 from delta_pks p where {pk_match})), \
             old_agg as (select {new_select}, count(1) as __ivm_ocount \
                         from old_changed group by {new_group}), \
             raw as (select {coalesced}, n.__ivm_dcount as __ivm_new_c, o.__ivm_ocount as __ivm_old_c \
                     from new_agg n full join old_agg o on {agg_match}), \
             counts as (select {state_list}, \
                               coalesce(__ivm_new_c - __ivm_old_c, __ivm_new_c, -__ivm_old_c) as __ivm_dcount \
                        from raw \
                        where coalesce(__ivm_new_c - __ivm_old_c, __ivm_new_c, -__ivm_old_c) <> 0)",
            pks = quoted_list(&view.source.primary_keys),
        )
    } else {
        format!(
            "counts as (select {state_list}, __ivm_dcount from new_agg where __ivm_dcount <> 0)"
        )
    };
    // The append-only new_agg must sign its rows instead of filtering the
    // retractions out, so update pairs and deletes move the counts.
    let new_agg = if keyed {
        format!(
            "new_agg as (select {new_select}, count(1) as __ivm_dcount from delta \
                          where {delta_filter} group by {new_group})"
        )
    } else {
        let retract = source_retract_condition("delta", change_column(view.source));
        format!(
            "new_agg as (select {new_select}, \
                                sum(case when {retract} then -1 else 1 end) as __ivm_dcount \
                         from delta{plain_where} group by {new_group})"
        )
    };
    let merged_match = key_join_condition_null_safe("s", "c", &state_value_keys);
    let coalesced = state_value_keys
        .iter()
        .map(|key| format!("coalesce(s.{q}, c.{q}) as {q}", q = quote_ident(key)))
        .collect::<Vec<_>>()
        .join(", ");
    let already_match = state_value_keys
        .iter()
        .map(|key| format!("(a.{q} IS NOT DISTINCT FROM {q})", q = quote_ident(key)))
        .collect::<Vec<_>>()
        .join(" and ");
    let active_source = if active_keyed {
        "state_active_input"
    } else {
        "state"
    };
    // With a keyed state lookup the caller registers the affected keys'
    // current state rows as `already_input`; the replay guard then reads
    // those rows instead of scanning the whole state table for this
    // epoch's inserts.  Only counts keys can appear in `state_ins`, so
    // restricting the guard to them does not change the result.
    let already_source = if active_keyed {
        "already_input"
    } else {
        "state"
    };
    format!(
        "{new_agg}, \
         {counts}, \
         already as (select distinct {state_list} from {already_source} \
                     where \"rowKinds\" = 'insert' and \"__ivm_epoch\" = {epoch}), \
         active as (select * from {active_source} \
                    where \"rowKinds\" = 'insert' and \"__ivm_epoch\" <> {epoch}), \
         merged as (select {coalesced}, s.{value_count}, s.\"__ivm_epoch\" as __ivm_s_epoch, c.__ivm_dcount, \
                           coalesce(s.{value_count} + c.__ivm_dcount, s.{value_count}, c.__ivm_dcount) as __ivm_n_count \
                    from active s full join counts c on {merged_match}), \
         state_del as (select {state_list}, {value_count}, 'delete' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                       from merged where __ivm_s_epoch is not null and __ivm_dcount is not null), \
         state_ins as (select {state_list}, __ivm_n_count as {value_count}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                       from merged where __ivm_dcount is not null and __ivm_n_count > 0 \
                         and not exists (select 1 from already a where {already_match}))",
        value_count = quote_ident(IVM_VALUE_COUNT_COLUMN),
        active_source = active_source,
        already_source = already_source,
    )
}

/// SQL comparing the affected groups' recomputed extreme with the MV.
fn value_count_mv_sql(view: &ValueCountView<'_>, epoch: i64) -> String {
    let keys = quoted_list(view.group_keys);
    let value = quote_ident(IVM_VALUE_COLUMN);
    let affected_match = key_join_condition_null_safe("a", SOURCE_ALIAS, view.group_keys);
    let active_match = key_join_condition_null_safe("a", STORED_ALIAS, view.group_keys);
    let agg_match = key_join_condition_null_safe("a", RECOMPUTED_ALIAS, view.group_keys);
    format!(
        "with agg as (select {keys}, {agg} as {value} from state_now {SOURCE_ALIAS} \
                      where \"rowKinds\" = 'insert' and {value_count} > 0 \
                        and exists (select 1 from affected a where {affected_match}) \
                      group by {keys}), \
         mv_rows as (select * from mv where \"rowKinds\" = 'insert'), \
         already as (select distinct {keys} from mv_rows where \"__ivm_epoch\" = {epoch}), \
         active as (select * from mv_rows where \"__ivm_epoch\" <> {epoch}), \
         mv_del as (select {keys}, {value} as {value}, 'delete' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                    from active {STORED_ALIAS} where exists (select 1 from affected a where {active_match})), \
         mv_ins as (select {keys}, {value}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                    from agg {RECOMPUTED_ALIAS} where not exists (select 1 from already a where {agg_match}){having}) \
         select * from mv_del union all select * from mv_ins order by {keys}, \"rowKinds\"",
        agg = view.agg.sql(IVM_VALUE_COLUMN),
        value_count = quote_ident(IVM_VALUE_COUNT_COLUMN),
        having = view
            .having
            .map(|having| format!(" and ({having})"))
            .unwrap_or_default(),
    )
}

/// The materialized columns of a grouping-sets MV, in schema order.
fn grouping_sets_columns(view: &GroupingSetsView) -> Vec<String> {
    let mut columns = vec![IVM_GROUPING_COLUMN.to_string()];
    columns.extend(view.group_keys.iter().cloned());
    if view.aggregates.is_empty() {
        columns.push(IVM_SUM_COLUMN.to_string());
        columns.push(IVM_COUNT_COLUMN.to_string());
        columns.push(IVM_NONNULL_COUNT_COLUMN.to_string());
        if view.average {
            columns.push(IVM_AVG_COLUMN.to_string());
        }
    } else {
        columns.extend(view.aggregates.iter().map(|(_, column, _)| column.clone()));
    }
    for grouping in &view.grouping_columns {
        columns.push(grouping.name.clone());
    }
    columns
}

/// The rendered `GROUPING(key)` constants of one grouping set.
fn grouping_set_constants(
    view: &GroupingSetsView,
    index: usize,
) -> Vec<(String, String)> {
    let set = &view.groupings[index];
    view.grouping_columns
        .iter()
        .map(|grouping| {
            let value = if set.contains(&grouping.key) { 0 } else { 1 };
            (grouping.name.clone(), value.to_string())
        })
        .collect()
}

/// The rendered aggregate expressions of a grouping-sets view.
fn grouping_sets_aggregates(view: &GroupingSetsView) -> (String, String, String) {
    let value = match (&view.value_expr, &view.value_column) {
        (Some(expression), _) => Some(expression.clone()),
        (None, Some(column)) => Some(quote_ident(column)),
        (None, None) => None,
    };
    let aggregate_filter = view
        .aggregate_filter
        .as_deref()
        .map(|filter| format!(" filter (where {filter})"))
        .unwrap_or_default();
    let sum_expr = if view.average
        && let Some(value) = value.as_deref()
        && let Ok(field) = view.mv.schema.field_with_name(IVM_SUM_COLUMN)
        && let Some(sql_type) = decimal_sum_sql_type(field.data_type())
    {
        format!("cast(sum(cast({value} as {sql_type})){aggregate_filter} as {sql_type})")
    } else {
        match &value {
            Some(value) => format!("sum({value}){aggregate_filter}"),
            None => "sum(0)".to_string(),
        }
    };
    let nonnull_expr = match view
        .count_column
        .as_deref()
        .map(quote_ident)
        .or_else(|| value.clone())
    {
        Some(value) => format!("count({value}){aggregate_filter}"),
        None => "count(1)".to_string(),
    };
    let double_rows = view.average
        && averages_double_rows(
            &view.source.schema,
            view.value_expr.as_deref(),
            view.value_column.as_deref(),
        );
    let avg_expr = avg_from_rows_expression(
        &view.mv.schema,
        value.as_deref(),
        double_rows,
        &aggregate_filter,
        &sum_expr,
        &nonnull_expr,
    );
    (sum_expr, nonnull_expr, avg_expr)
}

/// One grouping set's aggregate rows over the current `src`.
fn grouping_sets_group_now(
    view: &GroupingSetsView,
    index: usize,
    src_where: &str,
) -> String {
    let set = &view.groupings[index];
    let keys = set
        .iter()
        .map(|key| view.group_keys[*key].clone())
        .collect::<Vec<_>>();
    let mut select = vec![format!("{index} as {}", quote_ident(IVM_GROUPING_COLUMN))];
    for key in &view.group_keys {
        if keys.contains(key) {
            select.push(quote_ident(key));
        } else {
            select.push(format!("NULL as {}", quote_ident(key)));
        }
    }
    if view.aggregates.is_empty() {
        let (sum_expr, nonnull_expr, avg_expr) = grouping_sets_aggregates(view);
        select.push(format!("{sum_expr} as {}", quote_ident(IVM_SUM_COLUMN)));
        select.push(format!("count(1) as {}", quote_ident(IVM_COUNT_COLUMN)));
        select.push(format!(
            "{nonnull_expr} as {}",
            quote_ident(IVM_NONNULL_COUNT_COLUMN)
        ));
        if view.average {
            select.push(format!("{avg_expr} as {}", quote_ident(IVM_AVG_COLUMN)));
        }
    } else {
        for (call, column, _) in &view.aggregates {
            select.push(format!("{call} as {}", quote_ident(column)));
        }
    }
    for (name, value) in grouping_set_constants(view, index) {
        select.push(format!("cast({value} as int) as {}", quote_ident(&name)));
    }
    let affected_filter = if keys.is_empty() {
        " and exists (select 1 from affected)".to_string()
    } else {
        format!(
            " and exists (select 1 from affected a where {})",
            key_join_condition_null_safe("a", SOURCE_ALIAS, &keys)
        )
    };
    let group_now = format!(
        "select {} from src {SOURCE_ALIAS} where {src_where}{affected_filter}{}",
        select.join(", "),
        group_by_clause(&keys)
    );
    match view.having.as_deref() {
        Some(having) => format!("select * from ({group_now}) t where ({having})"),
        None => group_now,
    }
}

/// One grouping set's current MV rows (matched by its grouped keys).
fn grouping_sets_delete(view: &GroupingSetsView, index: usize, epoch: i64) -> String {
    let set = &view.groupings[index];
    let keys = set
        .iter()
        .map(|key| view.group_keys[*key].clone())
        .collect::<Vec<_>>();
    let affected = if keys.is_empty() {
        "exists (select 1 from affected)".to_string()
    } else {
        format!(
            "exists (select 1 from affected a where {})",
            key_join_condition_null_safe("a", STORED_ALIAS, &keys)
        )
    };
    let columns = quoted_list(&grouping_sets_columns(view));
    format!(
        "select {columns}, 'delete' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
         from mv {STORED_ALIAS} where \"rowKinds\" = 'insert' and \"{epoch_column}\" <> {epoch} \
           and {grouping} = {index} and {affected}",
        epoch_column = IVM_EPOCH_COLUMN,
        grouping = quote_ident(IVM_GROUPING_COLUMN),
    )
}

/// One grouping set's recomputed rows, skipping the current epoch's writes.
fn grouping_sets_insert(
    view: &GroupingSetsView,
    index: usize,
    src_where: &str,
    epoch: i64,
) -> String {
    let set = &view.groupings[index];
    let keys = set
        .iter()
        .map(|key| view.group_keys[*key].clone())
        .collect::<Vec<_>>();
    let already = if keys.is_empty() {
        "true".to_string()
    } else {
        key_join_condition_null_safe("m", RECOMPUTED_ALIAS, &keys)
    };
    let group_now = grouping_sets_group_now(view, index, src_where);
    let columns = quoted_list(&grouping_sets_columns(view));
    format!(
        "select {columns}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
         from ({group_now}) {RECOMPUTED_ALIAS} \
         where not exists (select 1 from mv m where m.\"rowKinds\" = 'insert' \
             and m.\"{epoch_column}\" = {epoch} and m.{grouping} = {index} and ({already}))",
        epoch_column = IVM_EPOCH_COLUMN,
        grouping = quote_ident(IVM_GROUPING_COLUMN),
    )
}

/// An insert-only delta above this many rows is treated as a rebuilt
/// upstream snapshot: recompute the aggregate instead of reading the before
/// state for every key.
const SNAPSHOT_REBUILD_ROWS: usize = 1_000_000;

/// The refresh SQL of a grouping-sets view: the affected group tuples drive
/// every set, which recomputes and rewrites its rows.
fn grouping_sets_refresh_sql(view: &GroupingSetsView, epoch: i64) -> String {
    let keyed = !view.source.primary_keys.is_empty();
    let affected = affected_groups_sql(
        &view.source,
        &view.group_keys,
        keyed,
        view.filter.as_deref(),
        false,
    );
    let src_where = format!(
        "{}{}",
        source_delete_filter(SOURCE_ALIAS, change_column(&view.source)),
        filter_clause(view.filter.as_deref()),
    );
    let mut branches = Vec::new();
    for index in 0..view.groupings.len() {
        branches.push(grouping_sets_delete(view, index, epoch));
    }
    for index in 0..view.groupings.len() {
        branches.push(grouping_sets_insert(view, index, &src_where, epoch));
    }
    // Deletes must come before inserts of the same key, so the upsert keeps
    // the recomputed row (like the SUM/COUNT path).
    let mut order_keys = vec![IVM_GROUPING_COLUMN.to_string()];
    order_keys.extend(view.group_keys.iter().cloned());
    let order = quoted_list(&order_keys);
    format!(
        "with affected as ({affected}), combined as ({}) \
         select * from combined order by {order}, \"rowKinds\"",
        branches.join(" union all ")
    )
}

/// The rebuild SQL of a grouping-sets view: every set is recomputed over the
/// full source.
fn grouping_sets_rebuild_sql(view: &GroupingSetsView, epoch: i64) -> String {
    let src_where = format!(
        "{}{}",
        source_delete_filter("src", change_column(&view.source)),
        filter_clause(view.filter.as_deref()),
    );
    let columns = quoted_list(&grouping_sets_columns(view));
    let legacy = view.aggregates.is_empty();
    let (sum_expr, nonnull_expr, avg_expr) = grouping_sets_aggregates(view);
    let mut branches = Vec::new();
    for (index, set) in view.groupings.iter().enumerate() {
        let keys = set
            .iter()
            .map(|key| view.group_keys[*key].clone())
            .collect::<Vec<_>>();
        let mut select = vec![format!("{index} as {}", quote_ident(IVM_GROUPING_COLUMN))];
        for key in &view.group_keys {
            if keys.contains(key) {
                select.push(quote_ident(key));
            } else {
                select.push(format!("NULL as {}", quote_ident(key)));
            }
        }
        if legacy {
            select.push(format!("{sum_expr} as {}", quote_ident(IVM_SUM_COLUMN)));
            select.push(format!("count(1) as {}", quote_ident(IVM_COUNT_COLUMN)));
            select.push(format!(
                "{nonnull_expr} as {}",
                quote_ident(IVM_NONNULL_COUNT_COLUMN)
            ));
            if view.average {
                select.push(format!("{avg_expr} as {}", quote_ident(IVM_AVG_COLUMN)));
            }
        } else {
            for (call, column, _) in &view.aggregates {
                select.push(format!("{call} as {}", quote_ident(column)));
            }
        }
        for (name, value) in grouping_set_constants(view, index) {
            select.push(format!("cast({value} as int) as {}", quote_ident(&name)));
        }
        let rows = format!(
            "select {} from src where {src_where}{}",
            select.join(", "),
            group_by_clause(&keys)
        );
        branches.push(match view.having.as_deref() {
            Some(having) => format!("select * from ({rows}) t where ({having})"),
            None => rows,
        });
    }
    format!(
        "with grouped as ({}) \
         select {columns}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" from grouped",
        branches.join(" union all "),
    )
}

/// The MV range partitions that may hold affected groups, derived from the
/// refresh window.
///
/// When the MV is partitioned by columns the group keys carry, a group lies
/// entirely inside one partition, so the other partitions cannot feed an
/// affected group.  Skipping them is only sound when no source key can move
/// between partitions, which is exactly when the source's primary keys carry
/// all of its range partition columns.  `None` disables the pruning.
fn mv_partition_restriction(
    view: &SumCountView,
    window: &SourceWindow,
) -> Option<Vec<(String, Vec<String>)>> {
    let mv_partitions = &view.mv.range_partition_columns;
    if mv_partitions.is_empty()
        || !mv_partitions
            .iter()
            .all(|column| view.group_keys.contains(column))
        || !mv_partitions
            .iter()
            .all(|column| view.source.range_partition_columns.contains(column))
        || !view
            .source
            .range_partition_columns
            .iter()
            .all(|column| view.source.primary_keys.contains(column))
    {
        return None;
    }
    let mut restriction = mv_partitions
        .iter()
        .map(|column| (column.clone(), Vec::new()))
        .collect::<Vec<_>>();
    for files in &window.added_files {
        let values = parse_partition_values(
            &files.partition_desc,
            &view.source.range_partition_columns,
        )?;
        for (column, allowed) in restriction.iter_mut() {
            let index = view
                .source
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

/// The delete rows removing a dropped partition's contribution: every MV row
/// matching the partition predicate is retracted under `epoch`.
pub fn sum_count_cleanup_delete_sql(
    view: &SumCountView,
    predicates: &str,
    epoch: i64,
) -> String {
    let columns = view
        .mv
        .schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .filter(|name| name != IVM_ROW_KINDS_COLUMN && name != IVM_EPOCH_COLUMN)
        .map(|name| quote_ident(&name))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "select {columns}, 'delete' as \"{kinds}\", {epoch} as \"{epoch_column}\" \
         from mv where \"{kinds}\" = 'insert' and \"{epoch_column}\" <> {epoch} \
         and ({predicates})",
        kinds = IVM_ROW_KINDS_COLUMN,
        epoch_column = IVM_EPOCH_COLUMN,
    )
}

/// One unique grouping set and its narrow index.  A grouping set drops some
/// flat group keys; keeping one index per set lets every set read its affected
/// source rows by key.
struct GroupingSetIndexSpec {
    position: u32,
    keys: Vec<String>,
    exprs: Vec<String>,
}

fn grouping_set_index_specs(view: &GroupingSetsView) -> Vec<GroupingSetIndexSpec> {
    let mut specs: Vec<GroupingSetIndexSpec> = Vec::new();
    for (position, set) in view.groupings.iter().enumerate() {
        let keys = set
            .iter()
            .map(|index| view.group_keys[*index].clone())
            .collect::<Vec<_>>();
        let mut exprs = if view.group_exprs.is_empty() {
            Vec::new()
        } else {
            set.iter()
                .map(|index| view.group_exprs[*index].clone())
                .collect::<Vec<_>>()
        };
        if !exprs.is_empty() {
            if exprs.iter().all(|expression| expression.is_empty()) {
                exprs.clear();
            } else {
                for (expression, key) in exprs.iter_mut().zip(&keys) {
                    if expression.is_empty() {
                        *expression = key.clone();
                    }
                }
            }
        }
        if specs.iter().any(|spec| spec.keys == keys) {
            continue;
        }
        specs.push(GroupingSetIndexSpec {
            position: position as u32,
            keys,
            exprs,
        });
    }
    specs
}

impl IvmRuntime {
    /// Persist a sum/count view spec (idempotent).
    pub async fn register_view(&self, view: &SumCountView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Create or reuse the all-groups accumulator state of a `HAVING`
    /// sum/count view.
    async fn ensure_sum_count_state(&self, view: &SumCountView) -> Result<IvmTable> {
        if let Some(existing) = self
            .metadata()
            .get_state(&view.view_id, StateRole::SumCountState)
            .await?
        {
            let table = self.open_table_by_id(&existing.table_id).await?;
            if table.schema == view.mv.schema
                && table.primary_keys == view.mv.primary_keys
                && table.effective_bucket_columns() == view.group_keys.as_slice()
            {
                return Ok(table);
            }
            self.metadata()
                .unregister_state(&view.view_id, StateRole::SumCountState)
                .await?;
            let _ = self
                .client
                .drop_table(&table.table_name, &table.namespace)
                .await;
        }
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let mut options = IvmTableOptions::new(
            format!("{}__ivm_sum_state_{suffix}", view.mv.table_name),
            format!("{}__ivm_sum_state_{suffix}", view.mv.table_path),
            view.mv.schema.clone(),
        )
        .with_namespace(view.mv.namespace.clone())
        .with_domain(view.mv.domain.clone())
        .with_creator(view.mv.creator.clone())
        .with_primary_keys(view.mv.primary_keys.clone())
        .with_bucket_columns(view.group_keys.clone())
        .with_cdc_column(IVM_ROW_KINDS_COLUMN)
        .with_file_format(crate::table::keyed_state_file_format());
        options.hash_bucket_num = view.mv.hash_bucket_num.clone();
        if !view.mv.internal_columns.is_empty() {
            options = options.with_internal_columns(view.mv.internal_columns.clone());
        }
        let table = self.create_table(options).await?;
        self.metadata()
            .register_state(&view.view_id, StateRole::SumCountState, &table)
            .await?;
        Ok(table)
    }

    /// Refresh a `SUM`/`COUNT` view over the source changelog.
    ///
    /// The delta is aggregated in SQL (so any numeric value type works), the
    /// previous versions of changed keys are retracted through the as-of read
    /// and the result is merged with the current MV state: rows whose key was
    /// already written by this epoch are skipped, which makes a replay a
    /// no-op.
    /// The source columns a SUM/COUNT refresh reads: the merge key, the change
    /// column, the group/value/count columns and every column the aggregate
    /// expressions and predicates reference.
    ///
    /// The before-state read of a large source is the expensive one (a full pass
    /// at high change ratios), so pruning its projection keeps the scan to the
    /// columns the refresh consumes instead of the whole table schema.
    fn sum_count_source_projection(view: &SumCountView) -> Result<Option<SchemaRef>> {
        let mut columns = view.source.primary_keys.clone();
        if let Some(change) = change_column(&view.source) {
            columns.push(change.to_string());
        }
        for key in &view.group_keys {
            // A computed group key is an alias, not a source column; its inputs
            // come from the rendered expression below.
            if view.source.schema.field_with_name(key).is_ok() {
                columns.push(key.clone());
            }
        }
        columns.extend(view.value_column.clone());
        columns.extend(view.count_column.clone());
        let context = refresh_session();
        for expression in view
            .group_exprs
            .iter()
            .chain(view.value_expr.iter())
            .chain(view.aggregate_filter.iter())
            .chain(view.filter.iter())
        {
            columns.extend(filter_columns(&context, &view.source.schema, expression)?);
        }
        let mut seen = std::collections::HashSet::new();
        let ordered = view
            .source
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .filter(|name| columns.contains(name) && seen.insert(name.clone()))
            .collect::<Vec<_>>();
        if ordered.is_empty() {
            return Ok(None);
        }
        Ok(Some(project_schema(&view.source.schema, &ordered)?))
    }

    pub async fn refresh_sum_count(&self, view: &SumCountView) -> Result<Option<i64>> {
        self.register_view(view).await?;
        validate_sum_count_view(view)?;

        let window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.source,
                view.filter.as_deref(),
            )
            .await?;
        if window.added_files.is_empty() {
            return Ok(None);
        }
        let avg_from_rows = avg_needs_source_rows(view);
        let having_state = if !avg_from_rows && sum_count_having_state_eligible(view) {
            let state = self.ensure_sum_count_state(view).await?;
            if state.current_files(&self.client).await?.is_empty()
                && !view.mv.current_files(&self.client).await?.is_empty()
            {
                return Err(report!(
                    "sum/count view {} lost its HAVING accumulator state; \
                     a rebuild is required",
                    view.view_id
                )
                .attach(RebuildRequired));
            }
            Some(state)
        } else {
            None
        };
        // An internal view source materializes the old (delete) and new
        // (insert) payloads in its delta files.  A rebuild writes an
        // insert-only snapshot instead; when that snapshot is large, the
        // before-state path would build a filter for every source key, so
        // rebuild the aggregate as well.
        let view_source = view.having.is_none()
            && view.source.cdc_column.is_none()
            && view
                .source
                .schema
                .field_with_name(IVM_ROW_KINDS_COLUMN)
                .is_ok();
        // A rebuild of the upstream view truncates it and writes every row,
        // so the window contains exactly the source's current files.  Detect
        // that cheaply (file counts) and rebuild the aggregate directly
        // instead of reading 10M rows just to discover it is a snapshot.
        if view_source {
            let added = window
                .added_files
                .iter()
                .map(|group| group.files.len())
                .sum::<usize>();
            let current = view.source.current_files(&self.client).await?.len();
            if added > 0 && added == current {
                return self.rebuild_sum_count(view).await.map(Some);
            }
        }
        let check_context = refresh_session();
        let raw_delta = if view_source {
            Some(self.unmerged_groups_table_frame(
                &check_context,
                &view.source,
                window.added_files.clone(),
            )?)
        } else {
            None
        };
        crate::runtime::trace_rss("sum_count raw_delta");
        let raw_deletes = if let Some(raw) = &raw_delta {
            let rows = count_frame_rows(raw.clone()).await?;
            let deletes = count_frame_rows(
                raw.clone()
                    .filter(column_expr(IVM_ROW_KINDS_COLUMN).eq(lit("delete")))?,
            )
            .await?;
            if rows > SNAPSHOT_REBUILD_ROWS as u64 && deletes == 0 {
                return self.rebuild_sum_count(view).await.map(Some);
            }
            deletes
        } else {
            0
        };
        drop(check_context);
        crate::runtime::trace_rss("sum_count delta_counted");
        let record = match self
            .begin_window(&view.view_id, &window.identity, &view.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, window.cursors).await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        // Changed-partition pruning: with a partitioned MV whose partition
        // columns the group keys carry, only the changed partitions can hold
        // affected groups.
        let mv_partitions = mv_partition_restriction(view, &window);
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        if view.group_keys.is_empty() {
            // A global aggregate has no groups to prune and its MV is a
            // single row without a primary key, so the row is recomputed over
            // the current source and the MV is rewritten wholesale.
            let keyed = !view.source.primary_keys.is_empty();
            let context = refresh_session();
            let src = if keyed {
                self.current_table_frame(&context, &view.source)?
            } else {
                // Signed aggregation over an unkeyed CDC source needs the raw
                // retraction markers; a logical read drops them.
                let groups = view.source.current_groups(&self.client).await?;
                self.groups_table_frame(&context, &view.source, groups)?
            };
            context.register_table("src", src.into_view())?;
            view.mv.truncate(&self.client).await?;
            let sql = sum_count_rebuild_sql(view, keyed, epoch);
            let frame = context.sql(&sql).await?;
            commit_ids.extend(
                append_dataframe(&view.mv, &self.client, frame)
                    .await?
                    .commit_ids,
            );
            let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
            self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
                .await?;
            self.advance_cursors(&view.view_id, window.cursors).await?;
            return Ok(Some(epoch));
        }

        let context = refresh_session();
        // Use the raw delta only when it really is a changelog: a small
        // insert-only snapshot goes through the before-state path so the old
        // groups are subtracted exactly once.
        let changelog = raw_deletes > 0;
        let delta = match raw_delta {
            Some(raw) if changelog => raw,
            _ => self.groups_table_frame(
                &context,
                &view.source,
                window.added_files.clone(),
            )?,
        };
        let delta = project_group_keys_frame(
            &context,
            delta,
            &view.source.schema,
            &view.group_keys,
            &view.group_exprs,
        )?;
        let delta = cast_frame_columns(delta, &view.mv.schema, &view.group_keys)?;
        let keyed = !view.source.primary_keys.is_empty();
        let old_projection = Self::sum_count_source_projection(view)?;
        let old_schema = old_projection.as_ref().unwrap_or(&view.source.schema);
        let old_frame = if keyed && !changelog {
            let contribution = self
                .groups_table_frame(&context, &view.source, window.added_files.clone())?
                .select(
                    view.source
                        .primary_keys
                        .iter()
                        .map(|key| col(key.as_str()))
                        .collect::<Vec<_>>(),
                )?
                .distinct()?;
            let before = self
                .lookup_source_before_by_pks(
                    &context,
                    &view.source,
                    &window,
                    contribution,
                )
                .await?;
            let before = match old_projection.as_ref() {
                Some(projection) => project_frame(
                    before,
                    &projection
                        .fields()
                        .iter()
                        .map(|field| field.name().clone())
                        .collect::<Vec<_>>(),
                )?,
                None => before,
            };
            project_group_keys_frame(
                &context,
                before,
                old_schema,
                &view.group_keys,
                &view.group_exprs,
            )?
        } else {
            dataframe(&context, Vec::new(), old_schema)?
        };
        let old_frame = cast_frame_columns(old_frame, &view.mv.schema, &view.group_keys)?;
        crate::runtime::trace_rss("sum_count old_frame");

        if let Some(state) = &having_state {
            // Maintain every group in the accumulator state, then project the
            // changed groups passing HAVING into the MV.  Groups outside the
            // MV remain in the state, so crossing the HAVING threshold never
            // needs a source scan.
            let key_exprs = view
                .group_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();
            let mut affected = delta.clone().select(key_exprs.clone())?.distinct()?;
            if keyed && !changelog {
                affected = affected
                    .union(old_frame.clone().select(key_exprs)?.distinct()?)?
                    .distinct()?;
            }
            let active = self
                .lookup_source_by_join_keys_null_safe(
                    &context,
                    state,
                    affected.clone(),
                    &view.group_keys,
                    &state.primary_keys,
                    true,
                )
                .await?;
            let active = cast_frame_columns(active, &state.schema, &view.group_keys)?;
            context.register_table("active_input", active.clone().into_view())?;
            context.register_table("mv", active.into_view())?;
            context.register_table("delta", delta.into_view())?;
            if keyed && !changelog {
                context.register_table("old", old_frame.into_view())?;
            }
            let state_view = SumCountView {
                having: None,
                ..view.clone()
            };
            let state_sql =
                sum_count_refresh_sql(&state_view, keyed, epoch, changelog, true, false);
            let state_ops = context.sql(&state_sql).await?;
            let state_ops =
                collapse_update_delta(&self.metadata, &context, state, state_ops).await?;
            commit_ids.extend(
                append_dataframe(state, &self.client, state_ops)
                    .await?
                    .commit_ids,
            );
            self.checkpoint_epoch_states(&record).await?;

            let mv_context = refresh_session();
            mv_context.register_table("affected", affected.clone().into_view())?;
            let state_now = self
                .lookup_source_by_join_keys_null_safe(
                    &mv_context,
                    state,
                    affected.clone(),
                    &view.group_keys,
                    &state.primary_keys,
                    true,
                )
                .await?;
            let state_now =
                cast_frame_columns(state_now, &state.schema, &view.group_keys)?;
            mv_context.register_table("state_now", state_now.into_view())?;
            let old_mv = self
                .lookup_source_by_join_keys_null_safe(
                    &mv_context,
                    &view.mv,
                    affected,
                    &view.group_keys,
                    &view.mv.primary_keys,
                    true,
                )
                .await?;
            let old_mv = cast_frame_columns(old_mv, &view.mv.schema, &view.group_keys)?;
            mv_context.register_table("mv", old_mv.into_view())?;
            let mv_sql = sum_count_having_mv_sql(view, epoch);
            let frame = mv_context.sql(&mv_sql).await?;
            let frame =
                collapse_update_delta(&self.metadata, &mv_context, &view.mv, frame)
                    .await?;
            commit_ids.extend(
                append_dataframe(&view.mv, &self.client, frame)
                    .await?
                    .commit_ids,
            );
            let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
            self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
                .await?;
            self.advance_cursors(&view.view_id, window.cursors).await?;
            return Ok(Some(epoch));
        }

        let mut keyed_mv: Option<DataFrame> = None;
        let active_keyed =
            view.having.is_none() && view.mv.primary_keys == view.group_keys;
        if active_keyed {
            let key_exprs = view
                .group_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();
            let mut affected = delta.clone().select(key_exprs.clone())?.distinct()?;
            if keyed && !changelog {
                affected = affected
                    .union(old_frame.clone().select(key_exprs)?.distinct()?)?
                    .distinct()?;
            }
            // A group key may be NULL; the keyed lookup matches it with the
            // NULL group instead of falling back to a full MV scan.
            keyed_mv = Some(affected.clone());
            let active = self
                .lookup_source_by_join_keys_null_safe(
                    &context,
                    &view.mv,
                    affected,
                    &view.group_keys,
                    &view.mv.primary_keys,
                    true,
                )
                .await?;
            let active = cast_frame_columns(active, &view.mv.schema, &view.group_keys)?;
            context.register_table("active_input", active.into_view())?;
        }
        context.register_table("delta", delta.into_view())?;
        if keyed && !changelog {
            context.register_table("old", old_frame.into_view())?;
        }
        let recompute = view.having.is_some() || avg_from_rows;
        if recompute {
            let src = if keyed {
                self.current_table_frame(&context, &view.source)?
            } else {
                // The signed aggregation needs the retraction markers, which
                // a logical read drops.
                let groups = view.source.current_groups(&self.client).await?;
                self.groups_table_frame(&context, &view.source, groups)?
            };
            let src = project_group_keys_frame(
                &context,
                src,
                &view.source.schema,
                &view.group_keys,
                &view.group_exprs,
            )?;
            context.register_table("src", src.into_view())?;
        }
        let mv = if let Some(affected) = keyed_mv {
            self.lookup_source_by_join_keys_null_safe(
                &context,
                &view.mv,
                affected,
                &view.group_keys,
                &view.mv.primary_keys,
                true,
            )
            .await?
        } else {
            match &mv_partitions {
                Some(partitions) => {
                    self.current_table_frame_filtered_partitions(
                        &context,
                        &view.mv,
                        Vec::new(),
                        partitions,
                    )
                    .await?
                }
                None => self.current_table_frame(&context, &view.mv)?,
            }
        };
        context.register_table("mv", mv.into_view())?;
        crate::runtime::trace_rss("sum_count mv_frame");
        let sql =
            sum_count_refresh_sql(view, keyed, epoch, changelog, active_keyed, recompute);
        let frame = context.sql(&sql).await?;
        let frame =
            collapse_update_delta(&self.metadata, &context, &view.mv, frame).await?;
        crate::runtime::trace_rss("sum_count planned");
        commit_ids.extend(
            append_dataframe(&view.mv, &self.client, frame)
                .await?
                .commit_ids,
        );

        crate::runtime::trace_rss("sum_count appended");
        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, window.cursors).await?;
        Ok(Some(epoch))
    }

    /// Persist a min/max view spec (idempotent).
    pub async fn register_min_max_view(&self, view: &MinMaxView) -> Result<()> {
        self.register_state_tables(
            &view.view_id,
            &[(StateRole::Mv, &view.mv), (StateRole::State, &view.state)],
        )
        .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Persist a distinct aggregate view spec (idempotent).
    pub async fn register_distinct_agg_view(&self, view: &DistinctAggView) -> Result<()> {
        self.register_state_tables(
            &view.view_id,
            &[(StateRole::Mv, &view.mv), (StateRole::State, &view.state)],
        )
        .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Persist a grouping-sets view spec (idempotent).
    pub async fn register_grouping_sets_view(
        &self,
        view: &GroupingSetsView,
    ) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec()?)?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a grouping-sets view: the affected group tuples drive every
    /// grouping set, which recomputes and rewrites its rows.
    pub async fn refresh_grouping_sets(
        &self,
        view: &GroupingSetsView,
    ) -> Result<Option<i64>> {
        self.register_grouping_sets_view(view).await?;
        validate_grouping_sets_view(view)?;

        let window = self
            .collect_source_window(&view.view_id, &view.source)
            .await?;
        if window.added_files.is_empty() {
            return Ok(None);
        }
        let set_specs = grouping_set_index_specs(view);
        let has_empty_set = set_specs.iter().any(|spec| spec.keys.is_empty());
        let mut set_indexes: Vec<(GroupingSetIndexSpec, Option<IvmTable>)> = Vec::new();
        if !has_empty_set && !view.source.primary_keys.is_empty() {
            for spec in set_specs {
                let index = self
                    .ensure_narrow_group_index(
                        &view.view_id,
                        &view.source,
                        &view.mv,
                        &spec.keys,
                        &spec.exprs,
                        StateRole::GroupingSetIndex(spec.position),
                        &format!("grouping_set_{}", spec.position),
                        false,
                    )
                    .await?;
                set_indexes.push((spec, index));
            }
        }
        let record = match self
            .begin_window(&view.view_id, &window.identity, &view.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, window.cursors).await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        let context = refresh_session();
        let delta = project_group_keys_frame(
            &context,
            self.groups_table_frame(&context, &view.source, window.added_files.clone())?,
            &view.source.schema,
            &view.group_keys,
            &view.group_exprs,
        )?;
        context.register_table("delta", delta.clone().into_view())?;
        let old = if view.source.primary_keys.is_empty() {
            dataframe(&context, Vec::new(), &view.source.schema)?
        } else {
            // Only the changed primary keys need their previous group keys;
            // the full before image is not read.
            let key_exprs = view
                .source
                .primary_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();
            let contribution = delta.clone().select(key_exprs)?.distinct()?;
            let before = self
                .lookup_source_before_by_pks(
                    &context,
                    &view.source,
                    &window,
                    contribution,
                )
                .await?;
            project_group_keys_frame(
                &context,
                before,
                &view.source.schema,
                &view.group_keys,
                &view.group_exprs,
            )?
        };
        context.register_table("old", old.clone().into_view())?;
        let mut index_pks: Option<DataFrame> = None;
        let fallback_full = set_indexes.is_empty();
        if !fallback_full {
            for (spec, index) in &set_indexes {
                let key_exprs = spec
                    .keys
                    .iter()
                    .map(|key| col(key.as_str()))
                    .collect::<Vec<_>>();
                let affected = delta
                    .clone()
                    .select(key_exprs.clone())?
                    .distinct()?
                    .union(old.clone().select(key_exprs)?.distinct()?)?
                    .distinct()?;
                let pks = if let Some(index) = index {
                    commit_ids.extend(
                        self.update_narrow_group_index(
                            &context,
                            &view.source,
                            &spec.keys,
                            &spec.exprs,
                            index,
                            &delta,
                            &old,
                            epoch,
                        )
                        .await?,
                    );
                    self.read_narrow_index_keys(
                        &context,
                        &view.source,
                        &spec.keys,
                        index,
                        affected,
                    )
                    .await?
                } else {
                    let rows = self
                        .lookup_source_by_join_keys_null_safe(
                            &context,
                            &view.source,
                            affected,
                            &spec.keys,
                            &spec.keys,
                            true,
                        )
                        .await?;
                    rows.select(
                        view.source
                            .primary_keys
                            .iter()
                            .map(|key| col(key.as_str()))
                            .collect::<Vec<_>>(),
                    )?
                    .distinct()?
                };
                index_pks = Some(match index_pks {
                    Some(existing) => existing.union(pks)?,
                    None => pks,
                });
            }
        }
        let src = if fallback_full {
            self.current_table_frame(&context, &view.source)?
        } else {
            let pks = index_pks
                .expect("grouping sets have at least one index")
                .distinct()?;
            self.lookup_source_by_join_keys(
                &context,
                &view.source,
                pks,
                &view.source.primary_keys,
                &view.source.primary_keys,
                true,
            )
            .await?
        };
        let src = project_group_keys_frame(
            &context,
            src,
            &view.source.schema,
            &view.group_keys,
            &view.group_exprs,
        )?;
        context.register_table("src", src.into_view())?;
        let mv = if view.group_keys.is_empty() {
            self.current_table_frame(&context, &view.mv)?
        } else {
            let key_exprs = view
                .group_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();
            let affected_keys = delta
                .select(key_exprs.clone())?
                .distinct()?
                .union(old.select(key_exprs)?.distinct()?)?
                .distinct()?;
            // A grouping-set key may be NULL; the keyed lookup matches it
            // with the NULL group.  Each set probes the MV by its own key
            // columns plus the grouping id.
            let mut keyed: Option<DataFrame> = None;
            for (index, set) in view.groupings.iter().enumerate() {
                let columns = set
                    .iter()
                    .map(|position| view.group_keys[*position].clone())
                    .collect::<Vec<_>>();
                let mut contribution = affected_keys
                    .clone()
                    .select(
                        columns
                            .iter()
                            .map(|key| col(key.as_str()))
                            .collect::<Vec<_>>(),
                    )?
                    .distinct()?;
                contribution =
                    contribution.with_column(IVM_GROUPING_COLUMN, lit(index as i64))?;
                let mut input_columns = vec![IVM_GROUPING_COLUMN.to_string()];
                input_columns.extend(columns.clone());
                let table_columns = input_columns.clone();
                let frame = self
                    .lookup_source_by_join_keys_null_safe(
                        &context,
                        &view.mv,
                        contribution,
                        &input_columns,
                        &table_columns,
                        true,
                    )
                    .await?;
                keyed = Some(match keyed {
                    Some(existing) => existing.union(frame)?,
                    None => frame,
                });
            }
            keyed.ok_or_else(|| report!("grouping-sets view has no groupings"))?
        };
        context.register_table("mv", mv.into_view())?;
        let frame = context.sql(&grouping_sets_refresh_sql(view, epoch)).await?;
        commit_ids.extend(
            append_dataframe(&view.mv, &self.client, frame)
                .await?
                .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, window.cursors).await?;
        Ok(Some(epoch))
    }

    /// Rebuild a grouping-sets view from the full source state.
    pub async fn rebuild_grouping_sets(&self, view: &GroupingSetsView) -> Result<i64> {
        self.register_grouping_sets_view(view).await?;
        validate_grouping_sets_view(view)?;

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.mv.truncate(&self.client).await?;
        let set_specs = grouping_set_index_specs(view);
        let has_empty_set = set_specs.iter().any(|spec| spec.keys.is_empty());
        let mut set_indexes: Vec<(GroupingSetIndexSpec, Option<IvmTable>)> = Vec::new();
        if !has_empty_set && !view.source.primary_keys.is_empty() {
            for spec in set_specs {
                let index = self
                    .ensure_narrow_group_index(
                        &view.view_id,
                        &view.source,
                        &view.mv,
                        &spec.keys,
                        &spec.exprs,
                        StateRole::GroupingSetIndex(spec.position),
                        &format!("grouping_set_{}", spec.position),
                        true,
                    )
                    .await?;
                if let Some(index) = &index {
                    index.truncate(self.client()).await?;
                }
                set_indexes.push((spec, index));
            }
        }

        let baseline = self
            .source_baseline_for_filter(&view.source, view.filter.as_deref())
            .await?;
        let mv_versions_before =
            output_partition_versions(&self.client, &view.mv).await?;
        let record = match self
            .metadata
            .begin_epoch(
                &view.view_id,
                &format!("rebuild:{generation}"),
                &baseline.to_versions,
                &mv_versions_before,
            )
            .await?
        {
            BeginEpoch::Committed(record) => {
                self.advance_cursors(&view.view_id, baseline.cursors)
                    .await?;
                self.metadata
                    .set_view_status(&view.view_id, "active")
                    .await?;
                return Ok(record.epoch);
            }
            BeginEpoch::Created(record) | BeginEpoch::Pending(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        let context = refresh_session();
        let frame =
            self.groups_table_frame(&context, &view.source, baseline.groups.clone())?;
        let frame = project_group_keys_frame(
            &context,
            frame,
            &view.source.schema,
            &view.group_keys,
            &view.group_exprs,
        )?;
        for (_, index) in &set_indexes {
            if let Some(index) = index {
                commit_ids
                    .extend(self.seed_narrow_index(index, frame.clone(), epoch).await?);
            }
        }
        context.register_table("src", frame.into_view())?;
        let frame = context.sql(&grouping_sets_rebuild_sql(view, epoch)).await?;
        commit_ids.extend(
            append_dataframe(&view.mv, &self.client, frame)
                .await?
                .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, baseline.cursors)
            .await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }

    /// Rebuild a `SUM`/`COUNT` view from the full source state.
    pub async fn rebuild_sum_count(&self, view: &SumCountView) -> Result<i64> {
        self.register_view(view).await?;
        validate_sum_count_view(view)?;

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.mv.truncate(&self.client).await?;
        let having_state =
            if !avg_needs_source_rows(view) && sum_count_having_state_eligible(view) {
                let state = self.ensure_sum_count_state(view).await?;
                state.truncate(&self.client).await?;
                Some(state)
            } else {
                None
            };

        let baseline = self.source_baseline(&view.source).await?;
        let mv_versions_before =
            output_partition_versions(&self.client, &view.mv).await?;
        let record = match self
            .metadata
            .begin_epoch(
                &view.view_id,
                &format!("rebuild:{generation}"),
                &baseline.to_versions,
                &mv_versions_before,
            )
            .await?
        {
            BeginEpoch::Committed(record) => {
                self.advance_cursors(&view.view_id, baseline.cursors)
                    .await?;
                self.metadata
                    .set_view_status(&view.view_id, "active")
                    .await?;
                return Ok(record.epoch);
            }
            BeginEpoch::Created(record) | BeginEpoch::Pending(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        let context = refresh_session();
        let frame =
            self.groups_table_frame(&context, &view.source, baseline.groups.clone())?;
        let frame = project_group_keys_frame(
            &context,
            frame,
            &view.source.schema,
            &view.group_keys,
            &view.group_exprs,
        )?;
        context.register_table("src", frame.into_view())?;
        let rebuild_keyed = !view.source.primary_keys.is_empty();
        if let Some(state) = &having_state {
            let state_view = SumCountView {
                having: None,
                ..view.clone()
            };
            let state_frame = context
                .sql(&sum_count_rebuild_sql(&state_view, rebuild_keyed, epoch))
                .await?;
            commit_ids.extend(
                append_dataframe(state, &self.client, state_frame)
                    .await?
                    .commit_ids,
            );
            self.checkpoint_epoch_states(&record).await?;
            let mv_context = refresh_session();
            mv_context
                .register_table("state_src", Arc::new(self.table_provider(state)))?;
            let columns = view
                .mv
                .schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .filter(|name| name != IVM_ROW_KINDS_COLUMN && name != IVM_EPOCH_COLUMN)
                .map(|name| quote_ident(&name))
                .collect::<Vec<_>>()
                .join(", ");
            let having = view.having.as_deref().unwrap_or("true");
            let sql = format!(
                "select {columns}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                 from state_src where \"rowKinds\" = 'insert' and ({having})"
            );
            let frame = mv_context.sql(&sql).await?;
            commit_ids.extend(
                append_dataframe(&view.mv, &self.client, frame)
                    .await?
                    .commit_ids,
            );
        } else {
            let frame = context
                .sql(&sum_count_rebuild_sql(view, rebuild_keyed, epoch))
                .await?;
            commit_ids.extend(
                append_dataframe(&view.mv, &self.client, frame)
                    .await?
                    .commit_ids,
            );
        }

        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, baseline.cursors)
            .await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }

    /// Refresh a `MIN`/`MAX` view through its value-count state table.
    pub async fn refresh_min_max(&self, view: &MinMaxView) -> Result<Option<i64>> {
        self.register_min_max_view(view).await?;
        self.refresh_value_count(&ValueCountView {
            view_id: &view.view_id,
            source: &view.source,
            mv: &view.mv,
            state: &view.state,
            group_keys: &view.group_keys,
            group_exprs: &view.group_exprs,
            value_column: view.value_column.as_deref(),
            value_expr: view.value_expr.as_deref(),
            filter: view.filter.as_deref(),
            having: view.having.as_deref(),
            agg: ValueAgg::from(view.min_max),
        })
        .await
    }

    /// Refresh a `COUNT(DISTINCT)`/`SUM(DISTINCT)` view through the shared
    /// value-count state table.
    pub async fn refresh_distinct_agg(
        &self,
        view: &DistinctAggView,
    ) -> Result<Option<i64>> {
        self.register_distinct_agg_view(view).await?;
        // A multi-column distinct count has no signed per-value state (a row
        // contributes a tuple, not a value), so the affected groups are
        // recomputed from their current source rows.
        if view.value_columns.len() > 1 {
            let parts = view.recompute_parts();
            validate_recompute_view(&parts)?;
            return self.refresh_recomputed(&parts).await;
        }
        self.refresh_value_count(&ValueCountView {
            view_id: &view.view_id,
            source: &view.source,
            mv: &view.mv,
            state: &view.state,
            group_keys: &view.group_keys,
            group_exprs: &view.group_exprs,
            value_column: Some(&view.value_column),
            value_expr: None,
            filter: view.filter.as_deref(),
            having: view.having.as_deref(),
            agg: ValueAgg::from(view.agg),
        })
        .await
    }

    async fn refresh_value_count(
        &self,
        view: &ValueCountView<'_>,
    ) -> Result<Option<i64>> {
        // An empty key list is a global aggregate over the whole source.
        if view.group_exprs.is_empty() && !view.group_keys.is_empty() {
            validate_group_keys(view.source, view.group_keys, view.view_id)?;
        }
        group_key_fields(&view.source.schema, view.group_keys, view.group_exprs)?;
        validate_having(view.view_id, &view.mv.schema, view.having)?;
        let value_type = value_count_value_type(view)?;
        view.agg.result_type(&value_type)?;

        let window = self
            .collect_source_window_for_filter(view.view_id, view.source, view.filter)
            .await?;
        if window.added_files.is_empty() {
            return Ok(None);
        }
        let record = match self
            .begin_window(view.view_id, &window.identity, view.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(view.view_id, window.cursors).await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        if view.group_keys.is_empty() {
            // A global aggregate has no groups to prune and its MV is a
            // single row without a primary key, so the aggregate is
            // recomputed over the current source and the MV is rewritten
            // wholesale.
            let context = refresh_session();
            context.register_table("src", Arc::new(self.table_provider(view.source)))?;
            view.mv.truncate(&self.client).await?;
            let sql = value_count_global_sql(view, epoch);
            let frame = context.sql(&sql).await?;
            commit_ids.extend(
                append_dataframe(view.mv, &self.client, frame)
                    .await?
                    .commit_ids,
            );
            let mv_versions = output_partition_versions(&self.client, view.mv).await?;
            self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
                .await?;
            self.advance_cursors(view.view_id, window.cursors).await?;
            return Ok(Some(epoch));
        }

        let context = refresh_session();
        let raw_delta =
            self.groups_table_frame(&context, view.source, window.added_files.clone())?;
        let delta = project_group_keys_frame(
            &context,
            raw_delta.clone(),
            &view.source.schema,
            view.group_keys,
            view.group_exprs,
        )?;
        let keyed = !view.source.primary_keys.is_empty();
        let old_frame = if keyed {
            let contribution = raw_delta
                .select(
                    view.source
                        .primary_keys
                        .iter()
                        .map(|key| col(key.as_str()))
                        .collect::<Vec<_>>(),
                )?
                .distinct()?;
            let before = self
                .lookup_source_before_by_pks(&context, view.source, &window, contribution)
                .await?;
            project_group_keys_frame(
                &context,
                before,
                &view.source.schema,
                view.group_keys,
                view.group_exprs,
            )?
        } else {
            dataframe(&context, Vec::new(), &view.source.schema)?
        };

        context.register_table("delta", delta.into_view())?;
        if keyed {
            // Materialize once: the refresh CTE below is executed several
            // times, and each execution would otherwise repeat the
            // before-image lookup over the source.
            let schema = std::sync::Arc::new(old_frame.schema().as_arrow().clone());
            let batches = old_frame.collect().await?;
            let batches = if batches.is_empty() {
                vec![RecordBatch::new_empty(schema)]
            } else {
                batches
            };
            context.register_table("old", context.read_batches(batches)?.into_view())?;
        }
        context.register_table("state", Arc::new(self.table_provider(view.state)))?;
        let state_value_keys = view
            .group_keys
            .iter()
            .cloned()
            .chain(std::iter::once(IVM_VALUE_COLUMN.to_string()))
            .collect::<Vec<_>>();
        let state_key_list = quoted_list(&state_value_keys);
        let mut cte = value_count_refresh_cte(view, keyed, epoch, false);
        let affected_state_keys = context
            .sql(&format!(
                "with {cte} select distinct {state_key_list} from counts"
            ))
            .await?;
        let active_keyed = view.state.primary_keys == state_value_keys;
        if active_keyed {
            let active = self
                .lookup_source_by_join_keys_null_safe(
                    &context,
                    view.state,
                    affected_state_keys.clone(),
                    &state_value_keys,
                    &view.state.primary_keys,
                    true,
                )
                .await?;
            // Materialize once and serve both the `active` merge input and
            // the `already` replay guard from the same rows.
            let schema = std::sync::Arc::new(active.schema().as_arrow().clone());
            let batches = active.collect().await?;
            let batches = if batches.is_empty() {
                vec![RecordBatch::new_empty(schema)]
            } else {
                batches
            };
            context.register_table(
                "state_active_input",
                context.read_batches(batches.clone())?.into_view(),
            )?;
            context.register_table(
                "already_input",
                context.read_batches(batches)?.into_view(),
            )?;
            cte = value_count_refresh_cte(view, keyed, epoch, true);
        }

        let state_frame = context
            .sql(&format!(
                "with {cte} select * from state_del union all select * from state_ins \
                 order by {state_key_list}, \"rowKinds\""
            ))
            .await?;
        commit_ids.extend(
            append_dataframe(view.state, &self.client, state_frame)
                .await?
                .commit_ids,
        );
        self.checkpoint_epoch_states(&record).await?;

        let affected = context
            .sql(&format!(
                "with {cte} select distinct {} from counts",
                quoted_list(view.group_keys)
            ))
            .await?;
        // A group key may be NULL; the state and MV lookups match it with
        // the NULL group.
        let state_now = self
            .lookup_source_by_join_keys_null_safe(
                &context,
                view.state,
                affected.clone(),
                view.group_keys,
                view.group_keys,
                true,
            )
            .await?;
        context.register_table("state_now", state_now.into_view())?;
        context.register_table("affected", affected.clone().into_view())?;
        let mv = if view.mv.primary_keys == view.group_keys {
            self.lookup_source_by_join_keys_null_safe(
                &context,
                view.mv,
                affected,
                view.group_keys,
                &view.mv.primary_keys,
                true,
            )
            .await?
        } else {
            self.current_table_frame(&context, view.mv)?
        };
        context.register_table("mv", mv.into_view())?;
        let frame = context.sql(&value_count_mv_sql(view, epoch)).await?;
        commit_ids.extend(
            append_dataframe(view.mv, &self.client, frame)
                .await?
                .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(view.view_id, window.cursors).await?;
        Ok(Some(epoch))
    }

    /// Rebuild a `MIN`/`MAX` view from the full source state.
    pub async fn rebuild_min_max(&self, view: &MinMaxView) -> Result<i64> {
        self.register_min_max_view(view).await?;
        self.rebuild_value_count(&ValueCountView {
            view_id: &view.view_id,
            source: &view.source,
            mv: &view.mv,
            state: &view.state,
            group_keys: &view.group_keys,
            group_exprs: &view.group_exprs,
            value_column: view.value_column.as_deref(),
            value_expr: view.value_expr.as_deref(),
            filter: view.filter.as_deref(),
            having: view.having.as_deref(),
            agg: ValueAgg::from(view.min_max),
        })
        .await
    }

    /// Rebuild a `COUNT(DISTINCT)`/`SUM(DISTINCT)` view from the full source
    /// state.
    pub async fn rebuild_distinct_agg(&self, view: &DistinctAggView) -> Result<i64> {
        self.register_distinct_agg_view(view).await?;
        if view.value_columns.len() > 1 {
            let parts = view.recompute_parts();
            validate_recompute_view(&parts)?;
            return self.rebuild_recomputed(&parts).await;
        }
        self.rebuild_value_count(&ValueCountView {
            view_id: &view.view_id,
            source: &view.source,
            mv: &view.mv,
            state: &view.state,
            group_keys: &view.group_keys,
            group_exprs: &view.group_exprs,
            value_column: Some(&view.value_column),
            value_expr: None,
            filter: view.filter.as_deref(),
            having: view.having.as_deref(),
            agg: ValueAgg::from(view.agg),
        })
        .await
    }

    /// Rebuild a value-count view.
    ///
    /// Both the value-count state table and the MV are truncated and refilled
    /// from the current source state, published as `rebuild:<generation>`.
    async fn rebuild_value_count(&self, view: &ValueCountView<'_>) -> Result<i64> {
        // An empty key list is a global aggregate over the whole source.
        if view.group_exprs.is_empty() && !view.group_keys.is_empty() {
            validate_group_keys(view.source, view.group_keys, view.view_id)?;
        }
        group_key_fields(&view.source.schema, view.group_keys, view.group_exprs)?;
        validate_having(view.view_id, &view.mv.schema, view.having)?;
        let value_type = value_count_value_type(view)?;
        view.agg.result_type(&value_type)?;

        self.metadata
            .set_view_status(view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(view.view_id).await?;
        self.metadata.delete_cursors(view.view_id).await?;
        view.mv.truncate(&self.client).await?;
        view.state.truncate(&self.client).await?;

        let baseline = self
            .source_baseline_for_filter(view.source, view.filter)
            .await?;
        let mv_versions_before = output_partition_versions(&self.client, view.mv).await?;
        let record = match self
            .metadata
            .begin_epoch(
                view.view_id,
                &format!("rebuild:{generation}"),
                &baseline.to_versions,
                &mv_versions_before,
            )
            .await?
        {
            BeginEpoch::Committed(record) => {
                self.advance_cursors(view.view_id, baseline.cursors).await?;
                self.metadata
                    .set_view_status(view.view_id, "active")
                    .await?;
                return Ok(record.epoch);
            }
            BeginEpoch::Created(record) | BeginEpoch::Pending(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        if view.group_keys.is_empty() {
            // A global aggregate is recomputed over the baseline into the
            // single MV row (the state table stays empty).
            let context = refresh_session();
            context.register_table("src", Arc::new(self.table_provider(view.source)))?;
            let sql = value_count_global_sql(view, epoch);
            let frame = context.sql(&sql).await?;
            commit_ids.extend(
                append_dataframe(view.mv, &self.client, frame)
                    .await?
                    .commit_ids,
            );
            let mv_versions = output_partition_versions(&self.client, view.mv).await?;
            self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
                .await?;
            self.advance_cursors(view.view_id, baseline.cursors).await?;
            self.metadata
                .set_view_status(view.view_id, "active")
                .await?;
            return Ok(epoch);
        }

        let context = refresh_session();
        let frame =
            self.groups_table_frame(&context, view.source, baseline.groups.clone())?;
        let frame = project_group_keys_frame(
            &context,
            frame,
            &view.source.schema,
            view.group_keys,
            view.group_exprs,
        )?;
        context.register_table("src", frame.into_view())?;
        let state_sql = if view.source.primary_keys.is_empty() {
            let retract = source_retract_condition("src", change_column(view.source));
            let plain_where = filter_where(view.filter);
            format!(
                "select {}, {} as {}, \
                        sum(case when {retract} then -1 else 1 end) as {}, \
                        'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                 from src{plain_where} group by {}, {} \
                 having sum(case when {retract} then -1 else 1 end) > 0",
                quoted_list(view.group_keys),
                value_count_value_sql(view),
                quote_ident(IVM_VALUE_COLUMN),
                quote_ident(IVM_VALUE_COUNT_COLUMN),
                quoted_list(view.group_keys),
                value_count_value_sql(view),
            )
        } else {
            let src_where = format!(
                "{}{}",
                source_delete_filter("src", change_column(view.source)),
                filter_clause(view.filter),
            );
            format!(
                "select {}, {} as {}, count(1) as {}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
                 from src where {src_where} group by {}, {}",
                quoted_list(view.group_keys),
                value_count_value_sql(view),
                quote_ident(IVM_VALUE_COLUMN),
                quote_ident(IVM_VALUE_COUNT_COLUMN),
                quoted_list(view.group_keys),
                value_count_value_sql(view),
            )
        };
        let state_frame = context.sql(&state_sql).await?;
        commit_ids.extend(
            append_dataframe(view.state, &self.client, state_frame)
                .await?
                .commit_ids,
        );
        self.checkpoint_epoch_states(&record).await?;

        context.register_table("state_now", Arc::new(self.table_provider(view.state)))?;
        let rebuild = format!(
            "select {}, {} as {}, 'insert' as \"rowKinds\", {epoch} as \"__ivm_epoch\" \
             from state_now where \"rowKinds\" = 'insert' and {} > 0 group by {}",
            quoted_list(view.group_keys),
            view.agg.sql(IVM_VALUE_COLUMN),
            quote_ident(IVM_VALUE_COLUMN),
            quote_ident(IVM_VALUE_COUNT_COLUMN),
            quoted_list(view.group_keys),
        );
        let mv_sql = match view.having {
            Some(having) => format!("select * from ({rebuild}) t where {having}"),
            None => rebuild,
        };
        let mv_frame = context.sql(&mv_sql).await?;
        commit_ids.extend(
            append_dataframe(view.mv, &self.client, mv_frame)
                .await?
                .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(view.view_id, baseline.cursors).await?;
        self.metadata
            .set_view_status(view.view_id, "active")
            .await?;
        Ok(epoch)
    }
}

#[cfg(test)]
mod avg_formula_tests {
    use super::*;

    const NARROW_INTEGERS: [DataType; 6] = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
    ];

    fn table(name: &str, schema: SchemaRef, primary_keys: &[&str]) -> IvmTable {
        IvmTable {
            table_id: format!("table_{name}"),
            table_name: name.to_string(),
            namespace: "default".to_string(),
            domain: "public".to_string(),
            creator: String::new(),
            table_path: format!("file:///tmp/{name}"),
            schema,
            primary_keys: primary_keys.iter().map(|key| key.to_string()).collect(),
            range_partition_columns: Vec::new(),
            internal_columns: Vec::new(),
            bucket_columns: Vec::new(),
            hash_bucket_num: "1".to_string(),
            cdc_column: None,
            file_format: internal_file_format(),
            allow_fallback: true,
        }
    }

    fn source(value_type: &DataType) -> IvmTable {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("g", DataType::Utf8, false),
            Field::new("v", value_type.clone(), true),
        ]));
        table("src", schema, &["id"])
    }

    /// The SQL of every path that computes an AVG from source rows.
    struct RowPaths {
        rebuild: String,
        recompute: String,
        signed_rebuild: String,
        signed_recompute: String,
        grouping_sets: String,
    }

    /// `AVG(v)` grouped by `g`, or the average of `expression`.
    fn view(value_type: &DataType, expression: Option<&str>) -> SumCountView {
        let source = source(value_type);
        let keys = vec!["g".to_string()];
        let column = expression.is_none().then_some("v");
        let schema = sum_count_groups_mv_schema_for(
            &source.schema,
            &keys,
            &[],
            column,
            expression,
            true,
        )
        .unwrap();
        SumCountView {
            view_id: "view".to_string(),
            source,
            mv: table("mv", schema, &["g"]),
            group_keys: keys,
            group_exprs: Vec::new(),
            value_column: column.map(str::to_string),
            value_expr: expression.map(str::to_string),
            count_column: None,
            aggregate_filter: None,
            filter: None,
            having: None,
            average: true,
        }
    }

    fn row_paths(view: &SumCountView) -> RowPaths {
        let schema = grouping_sets_mv_schema_for(
            &view.source.schema,
            &view.group_keys,
            &[],
            view.value_column.as_deref(),
            view.value_expr.as_deref(),
            true,
            &[],
            &[],
        )
        .unwrap();
        let mut grouping_sets = GroupingSetsView::new(
            "sets",
            view.source.clone(),
            table("sets_mv", schema, &[]),
            view.group_keys.clone(),
            vec![vec![0], vec![]],
            view.value_column.clone(),
        )
        .with_average(true);
        grouping_sets.value_expr = view.value_expr.clone();
        RowPaths {
            rebuild: sum_count_rebuild_sql(view, true, 1),
            recompute: sum_count_refresh_sql(view, true, 1, false, false, true),
            signed_rebuild: sum_count_rebuild_sql(view, false, 1),
            signed_recompute: sum_count_refresh_sql(view, false, 1, false, false, true),
            grouping_sets: grouping_sets_rebuild_sql(&grouping_sets, 1),
        }
    }

    /// The incremental refresh divides `sum_v` by the count, so every path that
    /// reads rows has to divide the same sum.
    fn assert_divides_the_sum(view: &SumCountView, value: &str, case: &str) {
        let refresh = sum_count_refresh_sql(view, true, 1, false, true, false);
        assert!(
            refresh.contains(
                "cast(coalesce(sum_v + __ivm_dsum, sum_v, __ivm_dsum) as double) / cast(__ivm_n_nonnull as double)"
            ),
            "{case}: {refresh}"
        );
        let paths = row_paths(view);
        let division =
            format!("cast(sum({value}) as double) / cast(count({value}) as double)");
        for sql in [&paths.rebuild, &paths.recompute, &paths.grouping_sets] {
            assert!(sql.contains(&division), "{case}: {sql}");
            assert!(!sql.contains("avg("), "{case}: {sql}");
        }
        for sql in [&paths.signed_rebuild, &paths.signed_recompute] {
            assert!(!sql.contains("as decimal(38,0)"), "{case}: {sql}");
        }
    }

    fn assert_averages_double_rows(view: &SumCountView, value: &str, case: &str) {
        let paths = row_paths(view);
        let average = format!("avg(cast({value} as double))");
        for sql in [&paths.rebuild, &paths.recompute, &paths.grouping_sets] {
            assert!(sql.contains(&average), "{case}: {sql}");
        }
        let rounded = format!("cast(cast({value} as double) as decimal(38,0))");
        for sql in [&paths.signed_rebuild, &paths.signed_recompute] {
            assert!(sql.contains(&rounded), "{case}: {sql}");
        }
    }

    #[test]
    fn narrow_integer_avgs_use_the_refresh_formula_in_every_path() {
        for value_type in NARROW_INTEGERS {
            let case = value_type.to_string();
            assert_divides_the_sum(&view(&value_type, None), "\"v\"", &case);
        }
        // The type of the expression counts, not the type of its column.
        let expression = "CAST(v AS INT)";
        assert_divides_the_sum(
            &view(&DataType::Int64, Some(expression)),
            expression,
            expression,
        );
    }

    #[test]
    fn bigint_avgs_average_double_rows_in_every_path() {
        for value_type in [DataType::Int64, DataType::UInt64] {
            let case = value_type.to_string();
            assert_averages_double_rows(&view(&value_type, None), "\"v\"", &case);
        }
        let expression = "CAST(v AS BIGINT)";
        assert_averages_double_rows(
            &view(&DataType::Int32, Some(expression)),
            expression,
            expression,
        );
    }
}
