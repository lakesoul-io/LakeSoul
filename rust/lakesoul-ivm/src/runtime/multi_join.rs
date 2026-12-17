// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The multi-way join view: three or more sources flattened into one chain.

use super::*;
use datafusion::common::NullEquality;
use datafusion::logical_expr::LogicalPlanBuilder;

/// The most sources a **keyed** multi-way join maintains.  A keyed refresh
/// costs one delta join per changed source, so its cost is linear in the
/// chain length.
pub const MAX_KEYED_MULTI_JOIN_SOURCES: usize = 32;

/// The most sources an **append-only** multi-way join maintains.  Its refresh
/// is an inclusion-exclusion over the changed sources (one term per non-empty
/// subset), so the cap stays low.
pub const MAX_APPEND_ONLY_MULTI_JOIN_SOURCES: usize = 8;

/// The source cap of a multi-way join, keyed or append-only.
pub fn multi_join_source_limit(keyed: bool) -> usize {
    if keyed {
        MAX_KEYED_MULTI_JOIN_SOURCES
    } else {
        MAX_APPEND_ONLY_MULTI_JOIN_SOURCES
    }
}

/// One input of a multi-way inner join.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiJoinSource {
    /// The source table id.
    pub table_id: String,
    /// The side filter the contributing rows must satisfy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
}

/// One equality key pair of a multi-way join.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiJoinKey {
    /// The source index of the left column.
    pub left_source: usize,
    /// The left column name, or the hidden name a computed key is
    /// materialized under.
    pub left_column: String,
    /// The rendered expression materialized under `left_column`, when the key
    /// is computed on that side.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_expr: Option<String>,
    /// The source index of the right column.
    pub right_source: usize,
    /// The right column name, or the hidden name a computed key is
    /// materialized under.
    pub right_column: String,
    /// The rendered expression materialized under `right_column`, when the key
    /// is computed on that side.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub right_expr: Option<String>,
}

/// One output column of a multi-way join.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiJoinColumn {
    /// The source index the column comes from.
    pub source: usize,
    /// The source column name.
    pub column: String,
    /// The materialized view column name.
    pub name: String,
}

/// A residual predicate over the joined rows of a multi-way join: rendered
/// over the intermediate `__c{source}_{column}` aliases, with the columns
/// it reads so the frame builder projects them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiJoinPairFilter {
    /// The rendered predicate over the intermediate column aliases.
    pub expr: String,
    /// The `(source, column)` pairs the predicate reads.
    pub columns: Vec<(usize, String)>,
}

/// One non-equality condition between two sources of a multi-way join.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiJoinCondition {
    /// The source index of the left column.
    pub left_source: usize,
    /// The left column name.
    pub left_column: String,
    /// The source index of the right column.
    pub right_source: usize,
    /// The right column name.
    pub right_column: String,
    /// The comparison operator.
    pub op: CompareOp,
}

/// The row identity column of a source in a multi-way join output.
/// The MV partitions a multi-way join refresh can touch when only the base
/// source changed.
///
fn multi_join_pk_alias(source: usize, key: &str) -> String {
    format!("__pk{source}_{key}")
}

/// The primary keys of a multi-way join output, in schema order.
pub fn multi_join_primary_keys(primary_keys: &[Vec<String>]) -> Vec<String> {
    primary_keys
        .iter()
        .enumerate()
        .flat_map(|(source, keys)| {
            keys.iter().map(move |key| multi_join_pk_alias(source, key))
        })
        .collect()
}

/// The output fields of a multi-way join.
fn multi_join_output_fields(
    schemas: &[SchemaRef],
    columns: &[MultiJoinColumn],
) -> Result<Vec<Arc<Field>>> {
    let mut names = std::collections::HashSet::new();
    let mut fields = Vec::with_capacity(columns.len());
    for column in columns {
        if !names.insert(column.name.as_str()) {
            return Err(report!(
                "multi join output column {} is materialized twice",
                column.name
            ));
        }
        let schema = schemas.get(column.source).ok_or_else(|| {
            report!(
                "multi join output column {} references source {}",
                column.name,
                column.source
            )
        })?;
        let field = schema.field_with_name(&column.column).map_err(|_| {
            report!(
                "multi join output column {} is not in source {}",
                column.column,
                column.source
            )
        })?;
        fields.push(Arc::new(Field::new(
            column.name.clone(),
            field.data_type().clone(),
            field.is_nullable(),
        )));
    }
    Ok(fields)
}

/// The schema of a keyed multi-way join materialized view: the output columns,
/// every source's row identity, the row kind and the epoch.
pub fn multi_join_mv_schema_for(
    schemas: &[SchemaRef],
    primary_keys: &[Vec<String>],
    columns: &[MultiJoinColumn],
) -> Result<SchemaRef> {
    if schemas.len() != primary_keys.len() {
        return Err(report!("multi join needs one primary key list per source"));
    }
    let mut fields = multi_join_output_fields(schemas, columns)?;
    for (source, keys) in primary_keys.iter().enumerate() {
        let schema = &schemas[source];
        for key in keys {
            let field = schema.field_with_name(key)?;
            fields.push(Arc::new(Field::new(
                multi_join_pk_alias(source, key),
                field.data_type().clone(),
                false,
            )));
        }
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

/// The schema of an append-only multi-way join materialized view: the output
/// columns and the epoch.
pub fn multi_join_append_schema_for(
    schemas: &[SchemaRef],
    columns: &[MultiJoinColumn],
) -> Result<SchemaRef> {
    let mut fields = multi_join_output_fields(schemas, columns)?;
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// An inner equi-join of three or more sources maintained as one wide MV.
#[derive(Debug, Clone)]
pub struct MultiJoinView {
    /// The view id.
    pub view_id: String,
    /// The joined sources, in chain order.
    pub sources: Vec<IvmTable>,
    /// The side filters, parallel to [`Self::sources`].
    pub filters: Vec<Option<String>>,
    /// The materialized view table.
    pub mv: IvmTable,
    /// The equality key pairs.
    pub keys: Vec<MultiJoinKey>,
    /// The output columns.
    pub columns: Vec<MultiJoinColumn>,
    /// The non-equality pair conditions.
    pub conditions: Vec<MultiJoinCondition>,
    /// The residual predicates over the joined rows.
    pub pair_filters: Vec<MultiJoinPairFilter>,
    /// Every key comparison matches NULL with NULL.
    pub null_safe: bool,
}

impl MultiJoinView {
    pub fn new(
        view_id: impl Into<String>,
        sources: Vec<IvmTable>,
        mv: IvmTable,
        keys: Vec<MultiJoinKey>,
        columns: Vec<MultiJoinColumn>,
    ) -> Self {
        let filters = vec![None; sources.len()];
        Self {
            view_id: view_id.into(),
            sources,
            filters,
            mv,
            keys,
            columns,
            conditions: Vec::new(),
            pair_filters: Vec::new(),
            null_safe: false,
        }
    }

    /// The side filters, parallel to the sources.
    pub fn with_filters(mut self, filters: Vec<Option<String>>) -> Self {
        self.filters = filters;
        self
    }

    /// The non-equality pair conditions.
    pub fn with_conditions(mut self, conditions: Vec<MultiJoinCondition>) -> Self {
        self.conditions = conditions;
        self
    }

    /// The residual predicates over the joined rows.
    pub fn with_pair_filters(mut self, pair_filters: Vec<MultiJoinPairFilter>) -> Self {
        self.pair_filters = pair_filters;
        self
    }

    /// Whether the sources take the keyed (upsert) path.
    pub fn keyed(&self) -> bool {
        !self.sources[0].primary_keys.is_empty()
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::MultiJoin {
            view_id: self.view_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            sources: self
                .sources
                .iter()
                .zip(self.filters.iter())
                .map(|(source, filter)| MultiJoinSource {
                    table_id: source.table_id.clone(),
                    filter: filter.clone(),
                })
                .collect(),
            keys: self.keys.clone(),
            columns: self.columns.clone(),
            conditions: self.conditions.clone(),
            pair_filters: self.pair_filters.clone(),
            null_safe: self.null_safe,
        }
    }
}

/// The intermediate column name of a source column in a multi-way join.
pub(crate) fn multi_join_column_alias(source: usize, column: &str) -> String {
    format!("__c{source}_{column}")
}

/// Whether the join columns on a source include every one of its primary-key
/// columns, so each row of the already-connected input matches at most one
/// row of the new source.
fn join_columns_cover_primary_key(
    primary_keys: &[String],
    join_columns: &[&str],
) -> bool {
    !primary_keys.is_empty()
        && primary_keys
            .iter()
            .all(|primary| join_columns.iter().any(|column| *column == primary))
}

/// Pick a connected join order rooted at the largest source.  Each later
/// source can be joined to the already-connected set.  Prefer steps whose
/// join columns cover the new source's primary key (many-to-one) over joins
/// that can multiply rows on both sides; within a class prefer the smaller
/// source.
fn multi_join_source_order(
    source_count: usize,
    weights: &[u64],
    primary_keys: &[Vec<String>],
    keys: &[MultiJoinKey],
) -> Option<Vec<usize>> {
    if source_count < 2 || weights.len() != source_count {
        return None;
    }
    let mut root = 0;
    for source in 1..source_count {
        if weights[source] > weights[root] {
            root = source;
        }
    }
    let mut used = vec![false; source_count];
    used[root] = true;
    let mut order = vec![root];
    while order.len() < source_count {
        // (unconstrained, weight, source): false sorts before true.
        let mut next: Option<(bool, u64, usize)> = None;
        for source in 0..source_count {
            if used[source] {
                continue;
            }
            let mut connected = false;
            let mut join_columns = Vec::new();
            for key in keys {
                if key.left_source == source && used[key.right_source] {
                    connected = true;
                    join_columns.push(key.left_column.as_str());
                } else if key.right_source == source && used[key.left_source] {
                    connected = true;
                    join_columns.push(key.right_column.as_str());
                }
            }
            if !connected {
                continue;
            }
            let unique = join_columns_cover_primary_key(
                primary_keys.get(source).map(Vec::as_slice).unwrap_or(&[]),
                &join_columns,
            );
            let candidate = (!unique, weights[source], source);
            if next.is_none_or(|best| candidate < best) {
                next = Some(candidate);
            }
        }
        let (_, _, source) = next?;
        used[source] = true;
        order.push(source);
    }
    Some(order)
}

/// Join the source frames of a multi-way inner join, apply the pair
/// conditions and project the output (and, when keyed, every source's row
/// identity).
#[allow(clippy::too_many_arguments)]
fn multi_join_frame(
    context: &SessionContext,
    frames: Vec<DataFrame>,
    schemas: &[SchemaRef],
    primary_keys: &[Vec<String>],
    keys: &[MultiJoinKey],
    conditions: &[MultiJoinCondition],
    pair_filters: &[MultiJoinPairFilter],
    columns: &[MultiJoinColumn],
    keyed: bool,
    null_safe: bool,
    source_weights: Option<&[u64]>,
) -> Result<DataFrame> {
    let source_count = schemas.len();
    let mut needed: Vec<Vec<String>> = vec![Vec::new(); source_count];
    let mut push = |source: usize, column: &str| {
        if !needed[source].iter().any(|existing| existing == column) {
            needed[source].push(column.to_string());
        }
    };

    for key in keys {
        push(key.left_source, &key.left_column);
        push(key.right_source, &key.right_column);
    }
    for condition in conditions {
        push(condition.left_source, &condition.left_column);
        push(condition.right_source, &condition.right_column);
    }
    for filter in pair_filters {
        for (source, column) in &filter.columns {
            push(*source, column);
        }
    }
    for column in columns {
        push(column.source, &column.column);
    }
    if keyed {
        for (source, keys) in primary_keys.iter().enumerate() {
            for key in keys {
                push(source, key);
            }
        }
    }

    let mut projected: Vec<Option<DataFrame>> = Vec::with_capacity(source_count);
    for (source, frame) in frames.into_iter().enumerate() {
        // A computed key is materialized on its own source before the
        // projection: its expression reads the source's columns.
        let mut frame = frame;
        for key in keys {
            for (key_source, column, expr) in [
                (
                    key.left_source,
                    key.left_column.as_str(),
                    key.left_expr.as_deref(),
                ),
                (
                    key.right_source,
                    key.right_column.as_str(),
                    key.right_expr.as_deref(),
                ),
            ] {
                let Some(rendered) = expr.filter(|_| key_source == source) else {
                    continue;
                };
                let expression = context
                    .state()
                    .create_logical_expr(rendered, frame.schema())?;
                frame = frame.with_column(column, expression)?;
            }
        }
        let expressions = needed[source]
            .iter()
            .map(|column| {
                col(column.as_str()).alias(multi_join_column_alias(source, column))
            })
            .collect::<Vec<_>>();
        projected.push(Some(frame.select(expressions)?));
    }

    let order = source_weights.and_then(|weights| {
        multi_join_source_order(source_count, weights, primary_keys, keys)
    });
    let mut current = if let Some(order) = order {
        // Rebuild joins start from the largest source and grow through
        // connected sources.  DataFusion flattens inner joins in this order,
        // and the physical build-side rule picks the smaller input per step;
        // the largest source therefore stays on the streaming probe side.
        let mut used = vec![false; source_count];
        let first = order[0];
        used[first] = true;
        let mut current = projected[first]
            .take()
            .ok_or_else(|| report!("multi join view has no sources"))?;
        for &next in &order[1..] {
            let right = projected[next]
                .take()
                .ok_or_else(|| report!("multi join view has too few sources"))?;
            let mut left_names = Vec::new();
            let mut right_names = Vec::new();
            for key in keys {
                if key.left_source == next && used[key.right_source] {
                    right_names.push(multi_join_column_alias(next, &key.left_column));
                    left_names.push(multi_join_column_alias(
                        key.right_source,
                        &key.right_column,
                    ));
                } else if key.right_source == next && used[key.left_source] {
                    right_names.push(multi_join_column_alias(next, &key.right_column));
                    left_names
                        .push(multi_join_column_alias(key.left_source, &key.left_column));
                }
            }
            if left_names.is_empty() {
                let plan = LogicalPlanBuilder::new(current.logical_plan().clone())
                    .cross_join(right.logical_plan().clone())?
                    .build()?;
                current = DataFrame::new(context.state(), plan);
            } else if null_safe {
                let plan = LogicalPlanBuilder::new(current.logical_plan().clone())
                    .join_detailed(
                        right.logical_plan().clone(),
                        JoinType::Inner,
                        (left_names, right_names),
                        None,
                        NullEquality::NullEqualsNull,
                    )?
                    .build()?;
                current = DataFrame::new(context.state(), plan);
            } else {
                let left_refs = left_names.iter().map(String::as_str).collect::<Vec<_>>();
                let right_refs =
                    right_names.iter().map(String::as_str).collect::<Vec<_>>();
                current = current.join(
                    right,
                    JoinType::Inner,
                    &left_refs,
                    &right_refs,
                    None,
                )?;
            }
            used[next] = true;
        }
        current
    } else {
        let mut remaining = projected
            .into_iter()
            .map(|frame| {
                frame.ok_or_else(|| report!("multi join view has too few sources"))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut current = remaining
            .drain(..1)
            .next()
            .ok_or_else(|| report!("multi join view has no sources"))?;
        for source in 1..source_count {
            let right = remaining
                .drain(..1)
                .next()
                .ok_or_else(|| report!("multi join view has too few sources"))?;
            let mut left_names = Vec::new();
            let mut right_names = Vec::new();
            for key in keys.iter().filter(|key| key.right_source == source) {
                left_names
                    .push(multi_join_column_alias(key.left_source, &key.left_column));
                right_names.push(multi_join_column_alias(source, &key.right_column));
            }
            if left_names.is_empty() {
                let plan = LogicalPlanBuilder::new(current.logical_plan().clone())
                    .cross_join(right.logical_plan().clone())?
                    .build()?;
                current = DataFrame::new(context.state(), plan);
                continue;
            }
            let left_refs = left_names.iter().map(String::as_str).collect::<Vec<_>>();
            let right_refs = right_names.iter().map(String::as_str).collect::<Vec<_>>();
            current = if null_safe {
                let plan = LogicalPlanBuilder::new(current.logical_plan().clone())
                    .join_detailed(
                        right.logical_plan().clone(),
                        JoinType::Inner,
                        (left_names.clone(), right_names.clone()),
                        None,
                        NullEquality::NullEqualsNull,
                    )?
                    .build()?;
                DataFrame::new(context.state(), plan)
            } else {
                current.join(right, JoinType::Inner, &left_refs, &right_refs, None)?
            };
        }
        current
    };

    let mut clauses = conditions
        .iter()
        .map(|condition| {
            format!(
                "{} {} {}",
                quote_ident(&multi_join_column_alias(
                    condition.left_source,
                    &condition.left_column
                )),
                crate::sql::compare_op_sql(condition.op),
                quote_ident(&multi_join_column_alias(
                    condition.right_source,
                    &condition.right_column
                ))
            )
        })
        .collect::<Vec<_>>();
    clauses.extend(pair_filters.iter().map(|filter| filter.expr.clone()));
    if !clauses.is_empty() {
        current = apply_pair_filter(current, Some(&clauses.join(" AND ")))?;
    }

    let mut output = Vec::with_capacity(columns.len() + primary_keys.len());
    for column in columns {
        output.push(
            col(multi_join_column_alias(column.source, &column.column).as_str())
                .alias(column.name.as_str()),
        );
    }
    if keyed {
        for (source, keys) in primary_keys.iter().enumerate() {
            for key in keys {
                output.push(
                    col(multi_join_column_alias(source, key).as_str())
                        .alias(multi_join_pk_alias(source, key).as_str()),
                );
            }
        }
    }
    Ok(current.select(output)?)
}

/// Validate that a multi-way join view can be maintained.
fn validate_multi_join_view(view: &MultiJoinView) -> Result<()> {
    let source_count = view.sources.len();
    if source_count < 3 {
        return Err(report!(
            "multi join view {} needs at least three sources",
            view.view_id
        ));
    }
    let limit = multi_join_source_limit(view.keyed());
    if source_count > limit {
        return Err(report!(
            "multi join view {} supports at most {limit} {} sources",
            view.view_id,
            if view.keyed() { "keyed" } else { "append-only" }
        ));
    }
    if view.filters.len() != source_count {
        return Err(report!(
            "multi join view {}: one side filter per source is required",
            view.view_id
        ));
    }
    let context = refresh_session_local();
    let keyed = view.keyed();
    for (index, source) in view.sources.iter().enumerate() {
        if keyed != !source.primary_keys.is_empty() {
            return Err(report!(
                "multi join view {}: the sources must be all keyed or all append-only",
                view.view_id
            ));
        }
        if let Some(filter) = &view.filters[index] {
            parse_filter(&context, &source.schema, filter)?;
        }
        if keyed {
            for key in &source.primary_keys {
                let field = source.schema.field_with_name(key).map_err(|_| {
                    report!(
                        "multi join view {}: key column {key} is not in source {index}",
                        view.view_id
                    )
                })?;
                if field.is_nullable() {
                    return Err(report!(
                        "multi join view {}: key column {key} of source {index} must be non-nullable",
                        view.view_id
                    ));
                }
            }
        }
    }
    // A chain without keys is a cross join of every source.
    for key in &view.keys {
        if key.left_source >= source_count
            || key.right_source >= source_count
            || key.left_source >= key.right_source
        {
            return Err(report!(
                "multi join view {}: join keys must connect an earlier source to a later one",
                view.view_id
            ));
        }
        // A computed key is materialized by the runtime, so it only has to
        // resolve against its source; a plain key must be a source column.
        let left_type = match key.left_expr.as_deref() {
            Some(expr) => expression_type(&view.sources[key.left_source].schema, expr)?.0,
            None => view.sources[key.left_source]
                .schema
                .field_with_name(&key.left_column)
                .map_err(|_| {
                    report!(
                        "multi join view {}: column {} is not in source {}",
                        view.view_id,
                        key.left_column,
                        key.left_source
                    )
                })?
                .data_type()
                .clone(),
        };
        let right_type = match key.right_expr.as_deref() {
            Some(expr) => {
                expression_type(&view.sources[key.right_source].schema, expr)?.0
            }
            None => view.sources[key.right_source]
                .schema
                .field_with_name(&key.right_column)
                .map_err(|_| {
                    report!(
                        "multi join view {}: column {} is not in source {}",
                        view.view_id,
                        key.right_column,
                        key.right_source
                    )
                })?
                .data_type()
                .clone(),
        };
        if left_type != right_type {
            return Err(report!(
                "multi join view {}: join key {} has different types on its sources",
                view.view_id,
                key.left_column
            ));
        }
    }
    // A source without a key pair is cross joined (the chain's `FROM a, b`
    // and mixed keyless steps).
    for condition in &view.conditions {
        for (source, column) in [
            (condition.left_source, &condition.left_column),
            (condition.right_source, &condition.right_column),
        ] {
            if source >= source_count
                || view.sources[source].schema.field_with_name(column).is_err()
            {
                return Err(report!(
                    "multi join view {}: condition column {column} is not in source {source}",
                    view.view_id
                ));
            }
        }
    }
    for filter in &view.pair_filters {
        if filter.expr.trim().is_empty() {
            return Err(report!(
                "multi join view {}: a pair filter has no expression",
                view.view_id
            ));
        }
        for (source, column) in &filter.columns {
            if *source >= source_count
                || view.sources[*source]
                    .schema
                    .field_with_name(column)
                    .is_err()
            {
                return Err(report!(
                    "multi join view {}: pair filter column {column} is not in source {source}",
                    view.view_id
                ));
            }
        }
    }
    if view.columns.is_empty() {
        return Err(report!(
            "multi join view {} needs at least one output column",
            view.view_id
        ));
    }
    let mut names = std::collections::HashSet::new();
    for column in &view.columns {
        if column.source >= source_count
            || view.sources[column.source]
                .schema
                .field_with_name(&column.column)
                .is_err()
        {
            return Err(report!(
                "multi join view {}: output column {} is not in source {}",
                view.view_id,
                column.column,
                column.source
            ));
        }
        if !names.insert(column.name.as_str()) {
            return Err(report!(
                "multi join view {}: output column {} is materialized twice",
                view.view_id,
                column.name
            ));
        }
    }
    Ok(())
}

/// One undirected equality edge of a multi-way join, with the key columns
/// and computed-key expressions on each side.
struct MultiJoinEdge {
    left: usize,
    left_keys: Vec<String>,
    left_exprs: Vec<String>,
    right: usize,
    right_keys: Vec<String>,
    right_exprs: Vec<String>,
}

/// One source key set addressed through a narrow join-key index.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MultiJoinIndexSpec {
    source: usize,
    keys: Vec<String>,
    exprs: Vec<String>,
    position: u32,
}

/// Group the equality keys into edges between source pairs.  `None` means the
/// key graph cannot drive a per-source walk (a key within one source).
fn multi_join_edges(view: &MultiJoinView) -> Option<Vec<MultiJoinEdge>> {
    let mut edges: Vec<MultiJoinEdge> = Vec::new();
    for key in &view.keys {
        if key.left_source == key.right_source {
            return None;
        }
        let position = edges.iter().position(|edge| {
            (edge.left == key.left_source && edge.right == key.right_source)
                || (edge.left == key.right_source && edge.right == key.left_source)
        });
        let (left_column, left_expr, right_column, right_expr) = if position
            .is_some_and(|position| edges[position].left == key.right_source)
        {
            (
                key.right_column.clone(),
                key.right_expr.clone().unwrap_or_default(),
                key.left_column.clone(),
                key.left_expr.clone().unwrap_or_default(),
            )
        } else {
            (
                key.left_column.clone(),
                key.left_expr.clone().unwrap_or_default(),
                key.right_column.clone(),
                key.right_expr.clone().unwrap_or_default(),
            )
        };
        match position {
            Some(position) => {
                let edge = &mut edges[position];
                edge.left_keys.push(left_column);
                edge.left_exprs.push(left_expr);
                edge.right_keys.push(right_column);
                edge.right_exprs.push(right_expr);
            }
            None => edges.push(MultiJoinEdge {
                left: key.left_source,
                left_keys: vec![left_column],
                left_exprs: vec![left_expr],
                right: key.right_source,
                right_keys: vec![right_column],
                right_exprs: vec![right_expr],
            }),
        }
    }
    Some(edges)
}

/// The sources the equality keys reach from source 0.
fn multi_join_key_reach(view: &MultiJoinView) -> Vec<bool> {
    let mut reached = vec![false; view.sources.len()];
    if reached.is_empty() {
        return reached;
    }
    reached[0] = true;
    loop {
        let mut changed = false;
        for key in &view.keys {
            if key.left_source >= reached.len() || key.right_source >= reached.len() {
                return reached;
            }
            if reached[key.left_source] != reached[key.right_source] {
                reached[key.left_source] = true;
                reached[key.right_source] = true;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }
    reached
}

/// Whether a non-equality condition joins a source the equality keys do not
/// reach.  Such a theta edge has no key to probe, so an incremental walk would
/// read sources in full; the refresh asks for the full recompute instead.  A
/// pure cross join has no condition and stays on the incremental path, where
/// the cartesian product is the definition of the view.
fn multi_join_has_theta_edge(view: &MultiJoinView) -> bool {
    if view.conditions.is_empty() {
        return false;
    }
    let reached = multi_join_key_reach(view);
    view.conditions.iter().any(|condition| {
        condition.left_source >= reached.len()
            || condition.right_source >= reached.len()
            || !reached[condition.left_source]
            || !reached[condition.right_source]
    })
}

/// The key sets a keyed multi-join reads through a narrow join-key index: a
/// NULL-safe edge keeps NULLs, and a computed key has no source column to
/// look up directly.  A plain edge whose keys are a prefix of the target
/// source's primary key needs no index: the walk probes the source's own
/// PK locator directly (one lookup instead of index + PK lookup, and no
/// per-refresh index maintenance).
fn multi_join_index_specs(
    view: &MultiJoinView,
    edges: &[MultiJoinEdge],
) -> Vec<MultiJoinIndexSpec> {
    let mut specs: Vec<MultiJoinIndexSpec> = Vec::new();
    let mut push = |source: usize, keys: &[String], exprs: &[String]| {
        let primary_keys = &view.sources[source].primary_keys;
        let plain_pk_prefix = !keys.is_empty()
            && keys.len() <= primary_keys.len()
            && keys.iter().zip(primary_keys).all(|(key, pk)| key == pk)
            && exprs.iter().all(|expr| expr.is_empty());
        if plain_pk_prefix {
            return;
        }
        if specs
            .iter()
            .any(|spec| spec.source == source && spec.keys == keys)
        {
            return;
        }
        specs.push(MultiJoinIndexSpec {
            source,
            keys: keys.to_vec(),
            exprs: exprs.to_vec(),
            position: specs.len() as u32,
        });
    };
    for edge in edges {
        push(edge.left, &edge.left_keys, &edge.left_exprs);
        push(edge.right, &edge.right_keys, &edge.right_exprs);
    }
    specs
}

/// The narrow schema of a multi-join key index: the encoded join key, the
/// source primary key, the source range partition columns and bookkeeping.
/// No source payload column is copied.
fn multi_join_key_index_schema_for(source: &IvmTable) -> Result<SchemaRef> {
    let mut fields: Vec<Arc<Field>> = vec![Arc::new(Field::new(
        super::join_state::IVM_JOIN_KEY_COLUMN,
        DataType::Binary,
        false,
    ))];
    for key in &source.primary_keys {
        let field = source.schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            key.clone(),
            field.data_type().clone(),
            field.is_nullable(),
        )));
    }
    for column in &source.range_partition_columns {
        if source.primary_keys.contains(column) {
            continue;
        }
        let field = source.schema.field_with_name(column)?;
        fields.push(Arc::new(Field::new(
            column.clone(),
            field.data_type().clone(),
            field.is_nullable(),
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
    Ok(Arc::new(Schema::new(fields)))
}

fn multi_join_key_index_primary_keys(source: &IvmTable) -> Vec<String> {
    let mut keys = vec![super::join_state::IVM_JOIN_KEY_COLUMN.to_string()];
    keys.extend(source.primary_keys.iter().cloned());
    for column in &source.range_partition_columns {
        if !keys.contains(column) {
            keys.push(column.clone());
        }
    }
    keys
}

impl IvmRuntime {
    /// Persist a multi-way join view spec (idempotent).
    pub async fn register_multi_join_view(&self, view: &MultiJoinView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Materialize every computed key of one source on a frame.  A keyed walk
    /// selects key columns by name, so a computed key must exist before the
    /// frame contributes to an edge.
    fn materialize_multi_join_source_keys(
        context: &SessionContext,
        view: &MultiJoinView,
        source: usize,
        frame: DataFrame,
    ) -> Result<DataFrame> {
        let mut keys = Vec::new();
        let mut exprs = Vec::new();
        for key in &view.keys {
            for (key_source, column, expr) in [
                (key.left_source, &key.left_column, &key.left_expr),
                (key.right_source, &key.right_column, &key.right_expr),
            ] {
                if key_source == source && !keys.iter().any(|existing| existing == column)
                {
                    keys.push(column.clone());
                    exprs.push(expr.clone().unwrap_or_default());
                }
            }
        }
        super::join_state::materialize_join_keys(context, frame, &exprs, &keys)
    }

    /// The current source rows whose encoded join key occurs in
    /// `contribution`, resolved through one narrow multi-join key index.
    async fn lookup_multi_join_index_rows(
        &self,
        context: &SessionContext,
        source: &IvmTable,
        spec: &MultiJoinIndexSpec,
        index: &IvmTable,
        null_safe: bool,
        contribution: DataFrame,
    ) -> Result<DataFrame> {
        use super::keyed_plan::{
            IVM_STATE_COLUMN_PREFIX, IvmLookupTable, groups_by_bucket,
        };
        let mut contribution = contribution;
        // A plain equality join does not match NULL with NULL.
        if !null_safe {
            let mut keep: Option<Expr> = None;
            for key in &spec.keys {
                let term = col(key.as_str()).is_not_null();
                keep = Some(match keep {
                    Some(previous) => previous.and(term),
                    None => term,
                });
            }
            if let Some(keep) = keep {
                contribution = contribution.filter(keep)?;
            }
        }
        // Prune the index's partition groups by the plain key columns the
        // contribution already carries: the encoded binary key cannot prune
        // on its own, and listing every group costs one metadata query (and
        // one file open per group at execution) per partition.
        let restriction = {
            let plain_keys = spec
                .keys
                .iter()
                .zip(&spec.exprs)
                .filter(|(_, expr)| expr.is_empty())
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>();
            let key = super::keyed_plan::PkLookupKey::Columns {
                input_columns: plain_keys.clone(),
                table_columns: plain_keys,
                null_safe: false,
            };
            match super::keyed_plan::partition_pairs_for_key(
                &key,
                &index.range_partition_columns,
                contribution.schema().as_arrow(),
            ) {
                Some(pairs) => {
                    let batches = contribution.clone().collect().await?;
                    super::keyed_plan::partition_restriction_from_batches(
                        &batches, &pairs,
                    )
                }
                None => None,
            }
        };
        let contribution = super::joins::encode_join_key_frame(
            context,
            contribution,
            source,
            &spec.keys,
        )?
        .select(vec![col(super::join_state::IVM_JOIN_KEY_COLUMN)])?;
        let key_column = super::join_state::IVM_JOIN_KEY_COLUMN.to_string();
        let bucket_count =
            if index.bucket_columns.len() == 1 && index.bucket_columns[0] == key_column {
                index
                    .hash_bucket_num
                    .parse::<usize>()
                    .ok()
                    .filter(|count| *count > 1)
                    .unwrap_or(1)
            } else {
                1
            };
        let (groups, prepruned) = match &restriction {
            Some(restriction) => (
                index
                    .current_groups_for_partitions(&self.client, restriction)
                    .await?,
                true,
            ),
            None => (index.current_groups(&self.client).await?, false),
        };
        let groups = groups_by_bucket(groups, bucket_count);
        let provider = IvmLookupTable::binary(
            contribution,
            index.clone(),
            groups,
            key_column,
            bucket_count,
            true,
            Vec::new(),
        );
        let provider = if prepruned {
            provider.with_prepruned_groups()
        } else {
            provider
        };
        let frame = provider.into_dataframe(context).await?;
        let pks = frame
            .select(
                source
                    .primary_keys
                    .iter()
                    .map(|key| {
                        col(format!("{IVM_STATE_COLUMN_PREFIX}{key}")).alias(key.as_str())
                    })
                    .collect::<Vec<_>>(),
            )?
            .distinct()?;
        self.lookup_source_by_join_keys(
            context,
            source,
            pks,
            &source.primary_keys,
            &source.primary_keys,
            true,
        )
        .await
    }

    /// Fast path for a single changed source when every join edge is keyed by
    /// the joined source's primary key.  The changed rows seed a walk over the
    /// key graph; each reached source is probed by the edge keys instead of
    /// being read in full.
    #[allow(clippy::too_many_arguments)]
    async fn multi_join_single_source_terms(
        &self,
        context: &SessionContext,
        view: &MultiJoinView,
        changed: usize,
        window: &super::SourceWindow,
        schemas: &[SchemaRef],
        primary_keys: &[Vec<String>],
        edges: &[MultiJoinEdge],
        index_specs: &[MultiJoinIndexSpec],
        index_states: &mut Vec<(MultiJoinIndexSpec, IvmTable)>,
        commit_ids: &mut Vec<String>,
        epoch: i64,
    ) -> Result<Option<(DataFrame, Vec<Option<DataFrame>>)>> {
        if view
            .sources
            .iter()
            .any(|source| source.primary_keys.is_empty())
        {
            return Ok(None);
        }
        let source = &view.sources[changed];
        let delta =
            self.groups_table_frame(context, source, window.added_files.clone())?;
        let affected = delta
            .clone()
            .select(
                source
                    .primary_keys
                    .iter()
                    .map(|key| col(key.as_str()))
                    .collect::<Vec<_>>(),
            )?
            .distinct()?;
        let changed_rows = apply_side_filter(
            context,
            filter_deletes(delta, change_column(source))?,
            &source.schema,
            view.filters[changed].as_deref(),
        )?;
        let changed_rows = Self::materialize_multi_join_source_keys(
            context,
            view,
            changed,
            changed_rows,
        )?;
        let mut frames: Vec<Option<DataFrame>> = vec![None; view.sources.len()];
        frames[changed] = Some(changed_rows);
        loop {
            let mut progressed = false;
            for edge in edges {
                let pair = if frames[edge.left].is_some() && frames[edge.right].is_none()
                {
                    Some((edge.left, &edge.left_keys, edge.right, &edge.right_keys))
                } else if frames[edge.right].is_some() && frames[edge.left].is_none() {
                    Some((edge.right, &edge.right_keys, edge.left, &edge.left_keys))
                } else {
                    None
                };
                let Some((from, from_keys, to, to_keys)) = pair else {
                    continue;
                };
                let contribution = frames[from]
                    .as_ref()
                    .ok_or_else(|| report!("multi join source frame is missing"))?
                    .clone()
                    .select(
                        from_keys
                            .iter()
                            .zip(to_keys)
                            .map(|(from, to)| col(from.as_str()).alias(to.as_str()))
                            .collect::<Vec<_>>(),
                    )?
                    .distinct()?;
                let rows = if let Some(spec) = index_specs
                    .iter()
                    .find(|spec| spec.source == to && &spec.keys == to_keys)
                {
                    let index = match index_states.iter().find(|(existing, _)| {
                        existing.source == spec.source
                            && existing.keys == spec.keys
                            && existing.exprs == spec.exprs
                    }) {
                        Some((_, index)) => index.clone(),
                        None => {
                            let (index, ids) = self
                                .ensure_or_seed_multi_join_key_index(
                                    context, view, spec, epoch,
                                )
                                .await?;
                            commit_ids.extend(ids);
                            index_states.push((spec.clone(), index.clone()));
                            index
                        }
                    };
                    self.lookup_multi_join_index_rows(
                        context,
                        &view.sources[to],
                        spec,
                        &index,
                        view.null_safe,
                        contribution,
                    )
                    .await?
                } else if view.null_safe {
                    self.lookup_source_by_join_keys_null_safe(
                        context,
                        &view.sources[to],
                        contribution,
                        to_keys,
                        to_keys,
                        true,
                    )
                    .await?
                } else {
                    self.lookup_source_by_join_keys(
                        context,
                        &view.sources[to],
                        contribution,
                        to_keys,
                        to_keys,
                        true,
                    )
                    .await?
                };
                let rows = apply_side_filter(
                    context,
                    rows,
                    &view.sources[to].schema,
                    view.filters[to].as_deref(),
                )?;
                let rows =
                    Self::materialize_multi_join_source_keys(context, view, to, rows)?;
                frames[to] = Some(rows);
                progressed = true;
            }
            if !progressed {
                break;
            }
        }
        for (index, frame) in frames.iter_mut().enumerate() {
            if frame.is_none() {
                let source = &view.sources[index];
                let current = apply_side_filter(
                    context,
                    filter_deletes(
                        self.current_table_frame(context, source)?,
                        change_column(source),
                    )?,
                    &source.schema,
                    view.filters[index].as_deref(),
                )?;
                *frame = Some(Self::materialize_multi_join_source_keys(
                    context, view, index, current,
                )?);
            }
        }
        let frames = frames
            .into_iter()
            .map(|frame| {
                frame.ok_or_else(|| report!("multi join source frame is missing"))
            })
            .collect::<Result<Vec<_>>>()?;
        let current_rows = multi_join_frame(
            context,
            frames,
            schemas,
            primary_keys,
            &view.keys,
            &view.conditions,
            &view.pair_filters,
            &view.columns,
            true,
            view.null_safe,
            None,
        )?;
        let mut affected_sources = vec![None; view.sources.len()];
        affected_sources[changed] = Some(affected);
        Ok(Some((current_rows, affected_sources)))
    }

    /// Create and seed one join-key index on demand from the source's current
    /// state.  Existing populated indexes are refreshed incrementally.
    async fn ensure_or_seed_multi_join_key_index(
        &self,
        context: &SessionContext,
        view: &MultiJoinView,
        spec: &MultiJoinIndexSpec,
        epoch: i64,
    ) -> Result<(IvmTable, Vec<String>)> {
        let source = &view.sources[spec.source];
        let index = self
            .ensure_multi_join_key_index(&view.view_id, source, spec)
            .await?;
        if index.has_current_files(&self.client).await? {
            return Ok((index, Vec::new()));
        }
        let current = filter_deletes(
            self.current_table_frame(context, source)?,
            change_column(source),
        )?;
        let ids = self
            .seed_multi_join_key_index(context, &index, source, spec, current, epoch)
            .await?;
        Ok((index, ids))
    }

    /// Ensure one narrow join-key index of a keyed multi-join edge.
    async fn ensure_multi_join_key_index(
        &self,
        view_id: &str,
        source: &IvmTable,
        spec: &MultiJoinIndexSpec,
    ) -> Result<IvmTable> {
        let role = StateRole::MultiJoinKeyIndex(spec.position);
        let schema = multi_join_key_index_schema_for(source)?;
        let primary_keys = multi_join_key_index_primary_keys(source);
        if let Some(existing) = self.metadata().get_state(view_id, role).await? {
            let table = self.open_table_by_id(&existing.table_id).await?;
            if table.schema == schema && table.primary_keys == primary_keys {
                return Ok(table);
            }
            self.metadata().unregister_state(view_id, role).await?;
            let _ = self
                .client()
                .drop_table(&table.table_name, &table.namespace)
                .await;
        }
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let mut options = IvmTableOptions::new(
            format!("{}__ivm_join_key_index_{suffix}", source.table_name),
            format!("{}__ivm_join_key_index_{suffix}", source.table_path),
            schema,
        )
        .with_namespace(source.namespace.clone())
        .with_primary_keys(primary_keys)
        .with_bucket_columns(vec![super::join_state::IVM_JOIN_KEY_COLUMN.to_string()])
        .with_cdc_column(IVM_ROW_KINDS_COLUMN)
        .with_file_format(crate::table::keyed_state_file_format());
        let range_partitions = crate::table::state_range_partition_columns(
            source,
            &multi_join_key_index_primary_keys(source),
        );
        if !range_partitions.is_empty() {
            options = options.with_range_partition_columns(range_partitions);
        }
        options.hash_bucket_num = source.hash_bucket_num.clone();
        let table = create_ivm_table(self.client(), options).await?;
        self.metadata()
            .register_state(view_id, role, &table)
            .await?;
        Ok(table)
    }

    /// Seed a join-key index from the current source rows.
    async fn seed_multi_join_key_index(
        &self,
        context: &SessionContext,
        index: &IvmTable,
        source: &IvmTable,
        spec: &MultiJoinIndexSpec,
        frame: DataFrame,
        epoch: i64,
    ) -> Result<Vec<String>> {
        let fields = index
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .filter(|name| name != IVM_ROW_KINDS_COLUMN && name != IVM_EPOCH_COLUMN)
            .collect::<Vec<_>>();
        let frame = super::join_state::materialize_join_keys(
            context,
            frame,
            &spec.exprs,
            &spec.keys,
        )?;
        let frame =
            super::joins::encode_join_key_frame(context, frame, source, &spec.keys)?;
        let rows = project_frame(frame, &fields)?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        append_dataframe(index, self.client(), rows)
            .await
            .map(|outcome| outcome.commit_ids)
    }

    /// Apply the changed source rows to one join-key index: retract the old
    /// encoded key of every changed identity and insert its current key.
    async fn update_multi_join_key_index(
        &self,
        context: &SessionContext,
        index: &IvmTable,
        source: &IvmTable,
        spec: &MultiJoinIndexSpec,
        delta: &DataFrame,
        old: &DataFrame,
        epoch: i64,
    ) -> Result<Vec<String>> {
        let fields = index
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .filter(|name| name != IVM_ROW_KINDS_COLUMN && name != IVM_EPOCH_COLUMN)
            .collect::<Vec<_>>();
        let project = |frame: DataFrame| -> Result<DataFrame> {
            let frame = super::join_state::materialize_join_keys(
                context,
                frame,
                &spec.exprs,
                &spec.keys,
            )?;
            let frame =
                super::joins::encode_join_key_frame(context, frame, source, &spec.keys)?;
            project_frame(frame, &fields)
        };
        let old_rows = project(old.clone())?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let delta_rows = project(filter_deletes(delta.clone(), change_column(source))?)?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let mut rows = old_rows.union(delta_rows)?;
        let mut sort = index
            .primary_keys
            .iter()
            .map(|key| column_expr(key))
            .collect::<Vec<_>>();
        sort.push(column_expr(IVM_ROW_KINDS_COLUMN));
        rows = rows.sort_by(sort)?;
        append_dataframe(index, self.client(), rows)
            .await
            .map(|outcome| outcome.commit_ids)
    }

    /// Refresh a multi-way inner join view.
    ///
    /// A keyed refresh recomputes the current matches of the rows whose
    /// identities changed on any source and rewrites their tuples; an
    /// append-only refresh runs the inclusion-exclusion decomposition over the
    /// sources that changed in this window (one term per non-empty subset).
    pub async fn refresh_multi_join(&self, view: &MultiJoinView) -> Result<Option<i64>> {
        self.register_multi_join_view(view).await?;
        validate_multi_join_view(view)?;
        let keyed = view.keyed();
        for source in &view.sources {
            if !keyed {
                ensure_append_only(source, &view.view_id)?;
                // The append-only decomposition reads one as-of before state
                // per source; that only stays consistent for a single
                // partition.
                self.ensure_unpartitioned(source).await?;
            }
        }

        let mut windows = Vec::with_capacity(view.sources.len());
        for source in &view.sources {
            windows.push(self.collect_source_window(&view.view_id, source).await?);
        }
        if windows.iter().all(|window| window.added_files.is_empty()) {
            return Ok(None);
        }
        if keyed && multi_join_has_theta_edge(view) {
            // A pure non-equality (or disconnected) key graph has no key to
            // probe: an incremental walk would read every source in full.  The
            // rebuild path recomputes the same view and is reported as such;
            // the generated identity columns keep the Tier-2 SQL fallback from
            // being usable here.
            return Err(report!(
                "multi join view {} has no equality key path through every source; \
                 refreshing it requires a full recompute",
                view.view_id
            )
            .attach(RebuildRequired));
        }
        // A NULL-safe or computed edge has no plain source column to probe;
        // its narrow key index is maintained from the same source windows.
        let edges = multi_join_edges(view);
        let index_specs = edges
            .as_ref()
            .map(|edges| multi_join_index_specs(view, edges))
            .unwrap_or_default();
        // Key indexes are created and seeded lazily the first time a delta
        // walk actually probes that source through a non-PK join key.  Until
        // then the source's current state is authoritative, so no eager
        // 80M-row index copy is needed for a source that never changes.
        let mut index_states = Vec::with_capacity(index_specs.len());
        if keyed {
            for spec in &index_specs {
                if let Some(existing) = self
                    .metadata
                    .get_state(&view.view_id, StateRole::MultiJoinKeyIndex(spec.position))
                    .await?
                {
                    let index = self.open_table_by_id(&existing.table_id).await?;
                    let expected_schema =
                        multi_join_key_index_schema_for(&view.sources[spec.source])?;
                    let expected_keys =
                        multi_join_key_index_primary_keys(&view.sources[spec.source]);
                    if index.schema == expected_schema
                        && index.primary_keys == expected_keys
                        && index.has_current_files(&self.client).await?
                    {
                        index_states.push((spec.clone(), index));
                    }
                }
            }
        }
        let identity = windows
            .iter()
            .flat_map(|window| window.identity.iter().cloned())
            .collect::<Vec<_>>();
        let record = match self
            .begin_window(&view.view_id, &identity, &view.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                for window in windows {
                    self.advance_cursors(&view.view_id, window.cursors).await?;
                }
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();
        let context = refresh_session();
        for (spec, index) in &index_states {
            let source = &view.sources[spec.source];
            if !windows[spec.source].added_files.is_empty() {
                let window = &windows[spec.source];
                let delta = self.groups_table_frame(
                    &context,
                    source,
                    window.added_files.clone(),
                )?;
                let contribution = delta
                    .clone()
                    .select(
                        source
                            .primary_keys
                            .iter()
                            .map(|key| col(key.as_str()))
                            .collect::<Vec<_>>(),
                    )?
                    .distinct()?;
                let old = self
                    .lookup_source_before_by_pks(&context, source, window, contribution)
                    .await?;
                commit_ids.extend(
                    self.update_multi_join_key_index(
                        &context, index, source, spec, &delta, &old, epoch,
                    )
                    .await?,
                );
            }
        }
        let schemas = view
            .sources
            .iter()
            .map(|source| source.schema.clone())
            .collect::<Vec<_>>();
        let primary_keys = view
            .sources
            .iter()
            .map(|source| source.primary_keys.clone())
            .collect::<Vec<_>>();

        if keyed {
            let changed_indices = windows
                .iter()
                .enumerate()
                .filter(|(_, window)| !window.added_files.is_empty())
                .map(|(index, _)| index)
                .collect::<Vec<_>>();
            let legacy = || -> Result<(DataFrame, Vec<Option<DataFrame>>)> {
                let mut current = Vec::with_capacity(view.sources.len());
                let mut changed: Vec<Option<DataFrame>> =
                    Vec::with_capacity(view.sources.len());
                let mut affected: Vec<Option<DataFrame>> =
                    Vec::with_capacity(view.sources.len());
                for (index, (source, window)) in
                    view.sources.iter().zip(&windows).enumerate()
                {
                    let now = apply_side_filter(
                        &context,
                        filter_deletes(
                            self.current_table_frame(&context, source)?,
                            change_column(source),
                        )?,
                        &source.schema,
                        view.filters[index].as_deref(),
                    )?;
                    if window.added_files.is_empty() {
                        current.push(now);
                        changed.push(None);
                        affected.push(None);
                        continue;
                    }
                    let delta = self.groups_table_frame(
                        &context,
                        source,
                        window.added_files.clone(),
                    )?;
                    let key_names = source
                        .primary_keys
                        .iter()
                        .map(String::as_str)
                        .collect::<Vec<_>>();
                    let key_exprs = source
                        .primary_keys
                        .iter()
                        .map(|key| col(key.as_str()))
                        .collect::<Vec<_>>();
                    let delta_keys =
                        delta.clone().select(key_exprs.clone())?.distinct()?;
                    changed.push(Some(now.clone().join(
                        delta_keys,
                        JoinType::LeftSemi,
                        &key_names,
                        &key_names,
                        None,
                    )?));
                    affected.push(Some(delta.select(key_exprs)?.distinct()?));
                    current.push(now);
                }

                // The current matches of the changed rows, one term per changed
                // source and deduplicated across them.
                let mut terms = Vec::new();
                for index in 0..view.sources.len() {
                    let Some(changed_rows) = changed[index].clone() else {
                        continue;
                    };
                    let mut frames = current.clone();
                    frames[index] = changed_rows;
                    terms.push(multi_join_frame(
                        &context,
                        frames,
                        &schemas,
                        &primary_keys,
                        &view.keys,
                        &view.conditions,
                        &view.pair_filters,
                        &view.columns,
                        true,
                        view.null_safe,
                        None,
                    )?);
                }
                let mut current_rows = terms
                    .pop()
                    .ok_or_else(|| report!("multi join view has no changed sources"))?;
                for term in terms {
                    current_rows = current_rows.union(term)?;
                }
                Ok((current_rows.distinct()?, affected))
            };
            let (current_rows, affected) = if changed_indices.len() == 1 {
                match self
                    .multi_join_single_source_terms(
                        &context,
                        view,
                        changed_indices[0],
                        &windows[changed_indices[0]],
                        &schemas,
                        &primary_keys,
                        edges.as_deref().unwrap_or(&[]),
                        &index_specs,
                        &mut index_states,
                        &mut commit_ids,
                        epoch,
                    )
                    .await?
                {
                    Some(fast) => fast,
                    None => legacy()?,
                }
            } else {
                // Several sources changed in the same window.  When every
                // edge is keyed by its source primary key, run one keyed
                // delta walk per changed source and union the resulting
                // tuples.  A tuple with any changed row is reachable from at
                // least one of these starts.
                let mut terms = Vec::with_capacity(changed_indices.len());
                let mut affected: Vec<Option<DataFrame>> = vec![None; view.sources.len()];
                let mut fast_path = true;
                for &changed in &changed_indices {
                    match self
                        .multi_join_single_source_terms(
                            &context,
                            view,
                            changed,
                            &windows[changed],
                            &schemas,
                            &primary_keys,
                            edges.as_deref().unwrap_or(&[]),
                            &index_specs,
                            &mut index_states,
                            &mut commit_ids,
                            epoch,
                        )
                        .await?
                    {
                        Some((rows, source_affected)) => {
                            terms.push(rows);
                            for (index, rows) in source_affected.into_iter().enumerate() {
                                if rows.is_some() {
                                    affected[index] = rows;
                                }
                            }
                        }
                        None => {
                            fast_path = false;
                            break;
                        }
                    }
                }
                if fast_path {
                    let mut rows = terms.pop().ok_or_else(|| {
                        report!("multi join window has no changed source")
                    })?;
                    for term in terms {
                        rows = rows.union(term)?;
                    }
                    (rows.distinct()?, affected)
                } else {
                    legacy()?
                }
            };

            if !index_states.is_empty() {
                self.checkpoint_epoch_states(&record).await?;
            }
            let identity_names = multi_join_primary_keys(&primary_keys);
            let identity_refs = identity_names
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            let identity_exprs = identity_names
                .iter()
                .map(|name| col(name.as_str()))
                .collect::<Vec<_>>();
            // Read the old tuples of the changed source identities through
            // the MV primary-key lookup.  The same keyed rows written by this
            // epoch are also the replay guard, so no full MV scan is needed.
            //
            // The lookup key is extended with the MV identity columns the
            // join equalities tie to the changed source's PK columns.  Every
            // MV tuple satisfies those equalities, so the extra columns do
            // not change the match, but they carry the MV bucket columns
            // (source 0's identity prefix) into keys whose source is not
            // source 0, letting the lookup route to one bucket instead of
            // opening every MV file.
            let mut equivalence_classes: Vec<Vec<(usize, String)>> = Vec::new();
            for key in &view.keys {
                if key.left_expr.is_some() || key.right_expr.is_some() {
                    continue;
                }
                let left = (key.left_source, key.left_column.clone());
                let right = (key.right_source, key.right_column.clone());
                let left_at = equivalence_classes
                    .iter()
                    .position(|class| class.contains(&left));
                let right_at = equivalence_classes
                    .iter()
                    .position(|class| class.contains(&right));
                match (left_at, right_at) {
                    (Some(a), Some(b)) if a != b => {
                        let class = equivalence_classes.remove(b.max(a));
                        equivalence_classes[a.min(b)].extend(class);
                    }
                    (Some(_), Some(_)) => {}
                    (Some(a), None) => equivalence_classes[a].push(right),
                    (None, Some(b)) => equivalence_classes[b].push(left),
                    (None, None) => equivalence_classes.push(vec![left, right]),
                }
            }
            let mut old_rows: Option<DataFrame> = None;
            for (index, affected_rows) in affected.iter().enumerate() {
                let Some(affected_rows) = affected_rows else {
                    continue;
                };
                let mut input_columns = primary_keys[index].clone();
                let mut table_columns = primary_keys[index]
                    .iter()
                    .map(|key| multi_join_pk_alias(index, key))
                    .collect::<Vec<_>>();
                for (source, keys) in primary_keys.iter().enumerate() {
                    for column in keys {
                        let alias = multi_join_pk_alias(source, column);
                        if table_columns.contains(&alias) {
                            continue;
                        }
                        let node = (source, column.clone());
                        let Some(class) = equivalence_classes
                            .iter()
                            .find(|class| class.contains(&node))
                        else {
                            continue;
                        };
                        if let Some((_, affected_column)) = class
                            .iter()
                            .find(|(s, c)| *s == index && primary_keys[index].contains(c))
                        {
                            input_columns.push(affected_column.clone());
                            table_columns.push(alias);
                        }
                    }
                }
                let matching = self
                    .lookup_output_side(
                        &context,
                        &view.mv,
                        affected_rows,
                        &input_columns,
                        &table_columns,
                    )
                    .await?;
                old_rows = Some(match old_rows {
                    Some(existing) => existing.union(matching)?,
                    None => matching,
                });
            }
            let old_rows = old_rows
                .ok_or_else(|| report!("multi join view has no changed source"))?
                .distinct()?;
            let already = old_rows
                .clone()
                .filter(col(IVM_EPOCH_COLUMN).eq(lit(epoch)))?
                .select(identity_exprs.clone())?
                .distinct()?;
            let inserts = current_rows
                .join(
                    already,
                    JoinType::LeftAnti,
                    &identity_refs,
                    &identity_refs,
                    None,
                )?
                .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;

            // Retract the previous tuples of every changed row; this epoch's
            // writes are kept so a replay stays a no-op.
            let deletes = old_rows
                .filter(col(IVM_EPOCH_COLUMN).not_eq(lit(epoch)))?
                .distinct()?;
            let mut mv_columns = view
                .columns
                .iter()
                .map(|column| col(column.name.as_str()))
                .collect::<Vec<_>>();
            mv_columns.extend(identity_exprs.clone());
            let mut sort_exprs = identity_exprs;
            sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
            let rows = inserts
                .union(
                    deletes
                        .select(mv_columns)?
                        .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
                        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
                )?
                .sort_by(sort_exprs)?;
            commit_ids.extend(
                append_dataframe(&view.mv, &self.client, rows)
                    .await?
                    .commit_ids,
            );
        } else {
            let mut before = Vec::with_capacity(view.sources.len());
            let mut delta = Vec::with_capacity(view.sources.len());
            for (source, window) in view.sources.iter().zip(&windows) {
                before.push(
                    self.before_window_table_frame(
                        &context,
                        source,
                        &window.before_versions,
                    )
                    .await?,
                );
                delta.push(self.groups_table_frame(
                    &context,
                    source,
                    window.added_files.clone(),
                )?);
            }
            let changed_sources = (0..view.sources.len())
                .filter(|index| !windows[*index].added_files.is_empty())
                .collect::<Vec<_>>();
            let mut terms = Vec::new();
            for subset in 1usize..(1usize << changed_sources.len()) {
                let mut selected = vec![false; view.sources.len()];
                for (bit, index) in changed_sources.iter().enumerate() {
                    if subset & (1 << bit) != 0 {
                        selected[*index] = true;
                    }
                }
                let mut frames = Vec::with_capacity(view.sources.len());
                for index in 0..view.sources.len() {
                    let frame = if selected[index] {
                        delta[index].clone()
                    } else {
                        before[index].clone()
                    };
                    frames.push(apply_side_filter(
                        &context,
                        frame,
                        &schemas[index],
                        view.filters[index].as_deref(),
                    )?);
                }
                terms.push(multi_join_frame(
                    &context,
                    frames,
                    &schemas,
                    &primary_keys,
                    &view.keys,
                    &view.conditions,
                    &view.pair_filters,
                    &view.columns,
                    false,
                    view.null_safe,
                    None,
                )?);
            }
            if let Some(first) = terms.pop() {
                let mut combined = first;
                for term in terms {
                    combined = combined.union(term)?;
                }
                commit_ids.extend(
                    append_dataframe(
                        &view.mv,
                        &self.client,
                        combined.with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
                    )
                    .await?
                    .commit_ids,
                );
            }
        }

        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        for window in windows {
            self.advance_cursors(&view.view_id, window.cursors).await?;
        }
        Ok(Some(epoch))
    }

    /// Rebuild a multi-way join view from the full state of its sources.
    pub async fn rebuild_multi_join(&self, view: &MultiJoinView) -> Result<i64> {
        self.register_multi_join_view(view).await?;
        validate_multi_join_view(view)?;
        let keyed = view.keyed();
        for source in &view.sources {
            if !keyed {
                ensure_append_only(source, &view.view_id)?;
            }
        }

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.mv.truncate(&self.client).await?;
        let edges = multi_join_edges(view);
        let index_specs = edges
            .as_ref()
            .map(|edges| multi_join_index_specs(view, edges))
            .unwrap_or_default();
        // Join-key indexes are seeded lazily on the first refresh that needs
        // them; a rebuilt view drops any previous index state so the lazy
        // seeder sees the rebuilt source snapshot.
        for spec in &index_specs {
            let role = StateRole::MultiJoinKeyIndex(spec.position);
            if let Some(existing) = self.metadata.get_state(&view.view_id, role).await? {
                let table = self.open_table_by_id(&existing.table_id).await?;
                self.metadata.unregister_state(&view.view_id, role).await?;
                let _ = self
                    .client
                    .drop_table(&table.table_name, &table.namespace)
                    .await;
            }
        }

        let mut baselines = Vec::with_capacity(view.sources.len());
        for source in &view.sources {
            baselines.push(self.source_baseline(source).await?);
        }
        let to_versions = baselines
            .iter()
            .flat_map(|baseline| baseline.to_versions.iter().cloned())
            .collect::<Vec<_>>();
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
                for baseline in baselines {
                    self.advance_cursors(&view.view_id, baseline.cursors)
                        .await?;
                }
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

        if !baselines
            .iter()
            .any(|baseline| baseline.groups.iter().all(|group| group.files.is_empty()))
        {
            let schemas = view
                .sources
                .iter()
                .map(|source| source.schema.clone())
                .collect::<Vec<_>>();
            let primary_keys = view
                .sources
                .iter()
                .map(|source| source.primary_keys.clone())
                .collect::<Vec<_>>();
            let source_weights = baselines
                .iter()
                .map(|baseline| {
                    baseline
                        .groups
                        .iter()
                        .map(|group| group.total_bytes)
                        .sum::<u64>()
                })
                .collect::<Vec<_>>();
            let mut frames = Vec::with_capacity(view.sources.len());
            for (index, (source, baseline)) in
                view.sources.iter().zip(&baselines).enumerate()
            {
                let frame =
                    self.groups_table_frame(&context, source, baseline.groups.clone())?;
                let frame = if keyed {
                    filter_deletes(frame, change_column(source))?
                } else {
                    frame
                };
                frames.push(apply_side_filter(
                    &context,
                    frame,
                    &source.schema,
                    view.filters[index].as_deref(),
                )?);
            }
            let joined = multi_join_frame(
                &context,
                frames,
                &schemas,
                &primary_keys,
                &view.keys,
                &view.conditions,
                &view.pair_filters,
                &view.columns,
                keyed,
                view.null_safe,
                Some(&source_weights),
            )?;
            let joined = if keyed {
                joined
                    .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                    .with_column(IVM_EPOCH_COLUMN, lit(epoch))?
            } else {
                joined.with_column(IVM_EPOCH_COLUMN, lit(epoch))?
            };
            // The keyed writer's bounded sort orders the output by the MV
            // primary keys and spills under its write pool.  Do not add a
            // session-level SortExec here: the session memory pool may be
            // unbounded, so rebuilding a 600M-row multi-join would try to keep
            // the whole result in memory before the writer can stream it.
            commit_ids.extend(
                append_dataframe(&view.mv, &self.client, joined)
                    .await?
                    .commit_ids,
            );
        }

        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        for baseline in baselines {
            self.advance_cursors(&view.view_id, baseline.cursors)
                .await?;
        }
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }
}

#[cfg(test)]
mod key_filter_tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use tempfile::tempdir;

    const CHANGE_COLUMN: &str = "op";

    fn source_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
            Field::new(CHANGE_COLUMN, DataType::Utf8, false),
        ]))
    }

    fn batch(rows: &[(i64, i64, &str)]) -> RecordBatch {
        RecordBatch::try_new(
            source_schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    }

    /// A three-way keyed join whose incremental refresh must read only the
    /// rows matching the changed key, not the full sources.
    #[tokio::test]
    async fn a_keyed_refresh_reads_only_the_affected_keys() {
        let runtime = IvmRuntime::from_env().await.unwrap();
        runtime.init_schema().await.unwrap();
        let dir = tempdir().unwrap();
        let suffix = uuid::Uuid::new_v4().simple();
        let path = |name: &str| format!("file://{}", dir.path().join(name).display());
        let source = |name: String| {
            let runtime = &runtime;
            let path = path.clone();
            async move {
                runtime
                    .create_table(
                        IvmTableOptions::new(name.clone(), path(&name), source_schema())
                            .with_primary_keys(vec!["k".to_string()])
                            .with_cdc_column(CHANGE_COLUMN),
                    )
                    .await
                    .unwrap()
            }
        };
        let a = source(format!("ivm_mjk_a_{suffix}")).await;
        let b = source(format!("ivm_mjk_b_{suffix}")).await;
        let c = source(format!("ivm_mjk_c_{suffix}")).await;

        let schemas = [a.schema.clone(), b.schema.clone(), c.schema.clone()];
        let primary_keys = vec![
            vec!["k".to_string()],
            vec!["k".to_string()],
            vec!["k".to_string()],
        ];
        let columns = vec![
            MultiJoinColumn {
                source: 0,
                column: "v".to_string(),
                name: "av".to_string(),
            },
            MultiJoinColumn {
                source: 1,
                column: "v".to_string(),
                name: "bv".to_string(),
            },
            MultiJoinColumn {
                source: 2,
                column: "v".to_string(),
                name: "cv".to_string(),
            },
        ];
        let mv = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_mjk_mv_{suffix}"),
                    path("mv"),
                    multi_join_mv_schema_for(&schemas, &primary_keys, &columns).unwrap(),
                )
                .with_primary_keys(multi_join_primary_keys(&primary_keys)),
            )
            .await
            .unwrap();
        let key = |left: usize, right: usize| MultiJoinKey {
            left_source: left,
            left_column: "k".to_string(),
            left_expr: None,
            right_source: right,
            right_column: "k".to_string(),
            right_expr: None,
        };
        let view = MultiJoinView::new(
            format!("ivm_mjk_view_{suffix}"),
            vec![a.clone(), b.clone(), c.clone()],
            mv.clone(),
            vec![key(0, 1), key(1, 2)],
            columns,
        );

        let rows = (1..=200).map(|k| (k, k * 10, "insert")).collect::<Vec<_>>();
        for table in [&a, &b, &c] {
            table
                .append_batch(runtime.client(), batch(&rows))
                .await
                .unwrap();
        }
        let (_, bootstrap_io) = crate::observability::scope_refresh_io(
            "multi_join",
            runtime.refresh_multi_join(&view),
        )
        .await;
        assert!(bootstrap_io.rows_scanned() > 0);

        // One update in the first source: the keyed walk probes the two
        // neighbours by join key instead of reading all three sources.
        a.append_batch(runtime.client(), batch(&[(7, 777, "insert")]))
            .await
            .unwrap();
        let (_, io) = crate::observability::scope_refresh_io(
            "multi_join",
            runtime.refresh_multi_join(&view),
        )
        .await;
        assert_eq!(
            io.full_scans(),
            0,
            "a keyed multi-join refresh must not fall back to full source scans: {:?}",
            io.full_scan_tables()
        );
        assert!(
            io.rows_scanned() < 200,
            "only the affected key should be read, scanned {} rows",
            io.rows_scanned()
        );
    }
}

#[cfg(test)]
mod join_order_tests {
    use super::*;

    fn key_columns(
        left: usize,
        left_column: &str,
        right: usize,
        right_column: &str,
    ) -> MultiJoinKey {
        MultiJoinKey {
            left_source: left,
            left_column: left_column.to_string(),
            left_expr: None,
            right_source: right,
            right_column: right_column.to_string(),
            right_expr: None,
        }
    }

    fn key(left: usize, right: usize) -> MultiJoinKey {
        key_columns(left, &format!("k{left}"), right, &format!("k{right}"))
    }

    #[test]
    fn source_order_roots_at_largest_and_grows_through_keys() {
        let keys = vec![key(0, 1), key(1, 2), key(2, 3)];
        let primary_keys = vec![
            vec!["k0".to_string()],
            vec!["k1".to_string()],
            vec!["k2".to_string()],
            vec!["k3".to_string()],
        ];
        let order = multi_join_source_order(4, &[10, 1_000, 20, 5], &primary_keys, &keys)
            .expect("connected graph has a join order");
        assert_eq!(order, vec![1, 0, 2, 3]);
    }

    #[test]
    fn source_order_prefers_a_primary_key_edge_over_a_many_to_many_edge() {
        // Q05-like graph: the largest source joins supplier/nation/region
        // first.  Customer is smaller than orders but its only edge before
        // orders is joined is customer.nationkey = supplier.nationkey, which
        // multiplies rows; orders is connected through orders.orderkey =
        // lineitem.orderkey and must come first.
        let keys = vec![
            key_columns(0, "c_custkey", 1, "o_custkey"),
            key_columns(1, "o_orderkey", 2, "l_orderkey"),
            key_columns(2, "l_suppkey", 3, "s_suppkey"),
            key_columns(0, "c_nationkey", 3, "s_nationkey"),
            key_columns(3, "s_nationkey", 4, "n_nationkey"),
            key_columns(4, "n_regionkey", 5, "r_regionkey"),
        ];
        let primary_keys = vec![
            vec!["c_custkey".to_string()],
            vec!["o_orderkey".to_string()],
            vec!["l_orderkey".to_string(), "l_linenumber".to_string()],
            vec!["s_suppkey".to_string()],
            vec!["n_nationkey".to_string()],
            vec!["r_regionkey".to_string()],
        ];
        let order = multi_join_source_order(
            6,
            &[839, 4_200, 19_000, 53, 1, 1],
            &primary_keys,
            &keys,
        )
        .expect("connected graph has a join order");
        assert_eq!(order, vec![2, 3, 4, 5, 1, 0]);
    }

    #[test]
    fn source_order_requires_a_connected_key_graph() {
        let keys = vec![key(0, 1)];
        let primary_keys = vec![
            vec!["k0".to_string()],
            vec!["k1".to_string()],
            vec!["k2".to_string()],
        ];
        assert!(multi_join_source_order(3, &[1, 2, 3], &primary_keys, &keys).is_none());
    }
}
