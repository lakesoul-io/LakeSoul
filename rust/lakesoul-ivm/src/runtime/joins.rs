// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The pair-keyed join views: inner, lookup `LEFT`, pair-keyed left/right/full
//! and cross joins.

use super::*;
use datafusion::functions::core::expr_fn::get_field;
use datafusion::functions::string::expr_fn::{concat, octet_length};
use datafusion::logical_expr::Cast;

/// Which side of a join an output column comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinSide {
    /// The left (driving) source.
    Left,
    /// The right source.
    Right,
}

/// One payload column of a wide join output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinOutputColumn {
    /// The source side the column comes from.
    pub side: JoinSide,
    /// The source column name.
    pub column: String,
    /// The materialized view column name (the select alias, or the source
    /// column name).
    pub name: String,
}

/// The hidden MV column a condition-only column is materialized under: the
/// select list does not carry the column, but the pair filter has to compare
/// it, so the analyzer adds it as a wide payload under this name.
pub fn join_condition_column_name(side: JoinSide, column: &str) -> String {
    let side = match side {
        JoinSide::Left => "left",
        JoinSide::Right => "right",
    };
    format!("__ivm_cond_{side}_{column}")
}

/// The hidden MV column of the `index`-th computed join key.
pub fn join_key_expression_name(index: usize) -> String {
    format!("__ivm_key_{index}")
}

/// The rendered join-key expressions of a two-source join, aligned with its
/// `join_keys`; an empty entry means that key is a plain column of that side.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinKeyExprs {
    /// The left expressions, aligned with `join_keys`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left: Vec<String>,
    /// The right expressions, aligned with `join_keys`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub right: Vec<String>,
}

impl JoinKeyExprs {
    /// True when every key is a plain column of the sources.
    pub fn is_empty(&self) -> bool {
        self.left.iter().all(String::is_empty) && self.right.iter().all(String::is_empty)
    }
}

/// The key expressions of a join without computed keys.
static NO_KEY_EXPRS: JoinKeyExprs = JoinKeyExprs {
    left: Vec::new(),
    right: Vec::new(),
};

/// An inner equi-join view over two append-only sources.
///
/// The output is append-only: as long as both sides only grow, every joined
/// pair is produced exactly once across refreshes. Each refresh computes the
/// inclusion-exclusion delta
/// `ΔL ⋈ R_before + L_before ⋈ ΔR + ΔL ⋈ ΔR`, so the accumulated output always
/// equals `L_now ⋈ R_now`.
#[derive(Debug, Clone)]
pub struct JoinView {
    /// The view id.
    pub view_id: String,
    /// The left append-only source.
    pub left: IvmTable,
    /// The right append-only source.
    pub right: IvmTable,
    /// The append-only output table.
    pub output: IvmTable,
    /// The equi-join keys, present in both sources (any equality-comparable
    /// types).
    pub join_keys: Vec<String>,
    /// The right source's key columns when they differ from the left ones;
    /// empty means the keys share their names.
    pub right_keys: Vec<String>,
    /// The rendered key expressions aligned with `join_keys`; empty means
    /// every key is a same-named column of both sources.  A computed key is
    /// evaluated on each side and stored in the MV under its (hidden) key
    /// name.
    pub key_exprs: JoinKeyExprs,
    /// The payload column of the left source (any type).
    pub left_value: String,
    /// The payload column of the right source (any type).
    pub right_value: String,
    /// An optional filter the contributing left rows must satisfy.
    pub left_filter: Option<String>,
    /// An optional filter the contributing right rows must satisfy.
    pub right_filter: Option<String>,
    /// An optional filter over the joined pair's payload columns
    /// (`left_value` / `right_value`); non-equality join conditions.
    pub pair_filter: Option<String>,
    /// Whether a NULL join key matches another NULL join key
    /// (`IS NOT DISTINCT FROM` keys).
    pub null_safe: bool,
    /// The wide output columns; empty means the compact payload shape.
    pub output_columns: Vec<JoinOutputColumn>,
    /// Optional keyed output state table (same schema and keys as the output).
    pub state: Option<IvmTable>,
}

impl JoinView {
    pub fn new(
        view_id: impl Into<String>,
        left: IvmTable,
        right: IvmTable,
        output: IvmTable,
        join_key: impl Into<String>,
        left_value: impl Into<String>,
        right_value: impl Into<String>,
    ) -> Self {
        Self::new_with_join_keys(
            view_id,
            left,
            right,
            output,
            vec![join_key.into()],
            left_value,
            right_value,
        )
    }

    /// A new join view over several equi-join keys.
    pub fn new_with_join_keys(
        view_id: impl Into<String>,
        left: IvmTable,
        right: IvmTable,
        output: IvmTable,
        join_keys: Vec<String>,
        left_value: impl Into<String>,
        right_value: impl Into<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            left,
            right,
            output,
            join_keys,
            right_keys: Vec::new(),
            key_exprs: JoinKeyExprs::default(),
            left_value: left_value.into(),
            right_value: right_value.into(),
            output_columns: Vec::new(),
            left_filter: None,
            right_filter: None,
            pair_filter: None,
            null_safe: false,
            state: None,
        }
    }

    /// Attach the keyed state table that mirrors the join output.
    pub fn with_state(mut self, state: IvmTable) -> Self {
        self.state = Some(state);
        self
    }

    /// Only left rows matching `filter` contribute to the view.
    pub fn with_left_filter(mut self, filter: impl Into<String>) -> Self {
        self.left_filter = Some(filter.into());
        self
    }

    /// Only right rows matching `filter` contribute to the view.
    pub fn with_right_filter(mut self, filter: impl Into<String>) -> Self {
        self.right_filter = Some(filter.into());
        self
    }

    /// The right source's join keys when they differ from the left ones.
    pub fn with_right_keys(mut self, right_keys: Vec<String>) -> Self {
        self.right_keys = right_keys;
        self
    }

    /// Materialize a wide output instead of the single payload per side.
    pub fn with_output_columns(mut self, output_columns: Vec<JoinOutputColumn>) -> Self {
        self.output_columns = output_columns;
        self
    }

    /// Only joined pairs matching `filter` (over `left_value` /
    /// `right_value`) contribute to the view.
    pub fn with_pair_filter(mut self, filter: impl Into<String>) -> Self {
        self.pair_filter = Some(filter.into());
        self
    }

    /// Match NULL join keys with NULL join keys (`IS NOT DISTINCT FROM`).
    pub fn with_null_safe(mut self, null_safe: bool) -> Self {
        self.null_safe = null_safe;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::Join {
            view_id: self.view_id.clone(),
            left_table_id: self.left.table_id.clone(),
            right_table_id: self.right.table_id.clone(),
            output_table_id: self.output.table_id.clone(),
            join_keys: self.join_keys.clone(),
            right_keys: self.right_keys.clone(),
            key_exprs: self.key_exprs.clone(),
            left_value: self.left_value.clone(),
            right_value: self.right_value.clone(),
            output_columns: self.output_columns.clone(),
            payload_names: Vec::new(),
            left_filter: self.left_filter.clone(),
            right_filter: self.right_filter.clone(),
            pair_filter: self.pair_filter.clone(),
            null_safe: self.null_safe,
            state_table_id: self.state.as_ref().map(|state| state.table_id.clone()),
        }
    }
}

/// The schema of a [`JoinView`] output, deriving the join key and payload
/// types from the source schemas.
pub fn join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    join_keys: &[String],
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    join_view_schema_with_keys(
        left_schema,
        right_schema,
        join_keys,
        &NO_KEY_EXPRS,
        left_value,
        right_value,
    )
}

/// The schema of an append-only [`JoinView`] output with computed join keys.
pub fn join_view_schema_with_keys(
    left_schema: &Schema,
    right_schema: &Schema,
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    let mut fields = Vec::new();
    for (index, key) in join_keys.iter().enumerate() {
        let data_type = join_key_type(left_schema, join_keys, key_exprs, index)?;
        let nullable = join_key_nullable(left_schema, key, key_exprs, index)?;
        fields.push(Arc::new(Field::new(key, data_type, nullable)));
    }
    fields.push(Arc::new(Field::new(
        "left_value",
        field_type(left_schema, left_value)?,
        left_schema
            .field_with_name(left_value)
            .map(|field| field.is_nullable())
            .unwrap_or(true),
    )));
    fields.push(Arc::new(Field::new(
        "right_value",
        field_type(right_schema, right_value)?,
        right_schema
            .field_with_name(right_value)
            .map(|field| field.is_nullable())
            .unwrap_or(true),
    )));
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    let _ = right_schema;
    Ok(Arc::new(Schema::new(fields)))
}

/// The hidden column holding a left primary key in a keyed join output.
/// The MV partitions a keyed join refresh can touch when exactly one side
/// changed.
///
/// The join output carries each side's primary keys under an alias, so map
/// the source column to its output alias.  When both sides changed the other
/// side's matching rows can live in any partition, so no restriction is
/// returned.
fn single_side_join_mv_partitions(
    output: &IvmTable,
    left: &IvmTable,
    left_window: &SourceWindow,
    right: &IvmTable,
    right_window: &SourceWindow,
) -> Option<Vec<(String, Vec<String>)>> {
    let left_mapping = left
        .primary_keys
        .iter()
        .map(|key| (key.clone(), left_pk_alias(key)))
        .collect::<Vec<_>>();
    let right_mapping = right
        .primary_keys
        .iter()
        .map(|key| (key.clone(), right_pk_alias(key)))
        .collect::<Vec<_>>();
    match (
        left_window.added_files.is_empty(),
        right_window.added_files.is_empty(),
    ) {
        (false, true) => super::mv_partitions_for_source_mapped(
            output,
            left,
            left_window,
            &left_mapping,
        ),
        (true, false) => super::mv_partitions_for_source_mapped(
            output,
            right,
            right_window,
            &right_mapping,
        ),
        _ => None,
    }
}

fn left_pk_alias(key: &str) -> String {
    format!("__left_pk_{key}")
}

/// The hidden column holding a right primary key in a keyed join output.
fn right_pk_alias(key: &str) -> String {
    format!("__right_pk_{key}")
}

/// The hidden column a pair projection carries from its left frame: the left
/// primary keys' encoded row identity, computed **below** the join.  A struct
/// field access above a join would be pushed to the leaves by DataFusion's
/// leaf-expression rules, which re-expose both frames' columns under the
/// shared `?table?` placeholder and collide.
const LEFT_IDENTITY_COLUMN: &str = "__left_identity";

/// The right frame's encoded row identity (see [`LEFT_IDENTITY_COLUMN`]).
const RIGHT_IDENTITY_COLUMN: &str = "__right_identity";

/// The primary keys of a keyed [`JoinView`] output, in schema order.
pub fn keyed_join_output_primary_keys(
    left_primary_keys: &[String],
    right_primary_keys: &[String],
) -> Vec<String> {
    left_primary_keys
        .iter()
        .map(|key| left_pk_alias(key))
        .chain(right_primary_keys.iter().map(|key| right_pk_alias(key)))
        .collect()
}

/// Mark the leading join key columns nullable: a null-safe join matches NULL
/// keys with NULL keys, so its output can carry a NULL join key.
pub fn nullable_join_key_schema(schema: &SchemaRef, key_count: usize) -> SchemaRef {
    let fields = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if index < key_count {
                Arc::new(Field::new(field.name(), field.data_type().clone(), true))
            } else {
                field.clone()
            }
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The data type of one join key: the left expression when the key is
/// computed, otherwise the same-named left column.
fn join_key_type(
    left_schema: &Schema,
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    index: usize,
) -> Result<DataType> {
    match key_exprs.left.get(index).filter(|expr| !expr.is_empty()) {
        Some(expr) => Ok(expression_type(left_schema, expr)?.0),
        None => field_type(left_schema, &join_keys[index]),
    }
}

/// The schema of a [`JoinView`] output over two keyed (upsert/delete) sources.
///
/// The output is keyed by the pair of row identities (`__left_pk_*`,
/// `__right_pk_*`), so the view can retract and rewrite individual pairs as
/// either side changes. The join keys are non-nullable because NULL join keys
/// never match, and the payloads keep the nullability of their source columns.
pub fn keyed_join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    keyed_join_view_schema_with_keys(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        &NO_KEY_EXPRS,
        left_value,
        right_value,
    )
}

/// The schema of a keyed [`JoinView`] output with computed join keys.
pub fn keyed_join_view_schema_with_keys(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    keyed_join_schema_for(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        key_exprs,
        left_value,
        right_value,
        JoinSchema::Inner,
    )
}

/// The schema of a [`LeftJoinView`] output: the join keys keep the left
/// nullability and the right payload and right row identities are nullable.
pub fn left_join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    left_join_view_schema_with_keys(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        &NO_KEY_EXPRS,
        left_value,
        right_value,
    )
}

/// The schema of a [`LeftJoinView`] output with computed join keys.
#[allow(clippy::too_many_arguments)]
pub fn left_join_view_schema_with_keys(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    keyed_join_schema_for(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        key_exprs,
        left_value,
        right_value,
        JoinSchema::Left,
    )
}

#[allow(clippy::too_many_arguments)]
/// The schema of a [`FullJoinView`] output: both payloads and both row
/// identities are nullable.
pub fn full_join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    full_join_view_schema_with_keys(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        &NO_KEY_EXPRS,
        left_value,
        right_value,
    )
}

/// The schema of a [`FullJoinView`] output with computed join keys.
#[allow(clippy::too_many_arguments)]
pub fn full_join_view_schema_with_keys(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    keyed_join_schema_for(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        key_exprs,
        left_value,
        right_value,
        JoinSchema::Full,
    )
}

/// The schema of a [`CrossJoinView`] materialized view: one payload column
/// from each side, both row identities, the row kind and the epoch.
pub fn cross_join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    if left_primary_keys.is_empty() || right_primary_keys.is_empty() {
        return Err(report!(
            "a cross join view needs primary keys on both sources"
        ));
    }
    let left_field = left_schema.field_with_name(left_value)?;
    let right_field = right_schema.field_with_name(right_value)?;
    let mut fields = Vec::new();
    fields.push(Arc::new(Field::new(
        "left_value",
        left_field.data_type().clone(),
        left_field.is_nullable(),
    )));
    fields.push(Arc::new(Field::new(
        "right_value",
        right_field.data_type().clone(),
        right_field.is_nullable(),
    )));
    for key in left_primary_keys {
        let field = left_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            left_pk_alias(key),
            field.data_type().clone(),
            field.is_nullable(),
        )));
    }
    for key in right_primary_keys {
        let field = right_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            right_pk_alias(key),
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

/// The fields of a wide join output, in order.
fn wide_output_fields(
    left_schema: &Schema,
    right_schema: &Schema,
    output_columns: &[JoinOutputColumn],
) -> Result<Vec<Arc<Field>>> {
    wide_output_fields_with(left_schema, right_schema, output_columns, false, false)
}

/// The fields of a wide join output, with the nullability of either side
/// forced (outer joins pad the missing side).
pub(crate) fn wide_output_fields_with(
    left_schema: &Schema,
    right_schema: &Schema,
    output_columns: &[JoinOutputColumn],
    left_nullable: bool,
    right_nullable: bool,
) -> Result<Vec<Arc<Field>>> {
    let mut names = std::collections::HashSet::new();
    let mut fields = Vec::with_capacity(output_columns.len());
    for column in output_columns {
        if !names.insert(column.name.as_str()) {
            return Err(report!(
                "join output column {} is materialized twice",
                column.name
            ));
        }
        let (schema, forced) = match column.side {
            JoinSide::Left => (left_schema, left_nullable),
            JoinSide::Right => (right_schema, right_nullable),
        };
        let field = schema.field_with_name(&column.column).map_err(|_| {
            report!(
                "join output column {} is not in the {} source",
                column.column,
                match column.side {
                    JoinSide::Left => "left",
                    JoinSide::Right => "right",
                }
            )
        })?;
        fields.push(Arc::new(Field::new(
            column.name.clone(),
            field.data_type().clone(),
            forced || field.is_nullable(),
        )));
    }
    Ok(fields)
}

/// The schema of a wide outer [`LeftJoinView`] / [`FullJoinView`] output:
/// the fields are nullable because an unmatched row pads one side.
pub fn wide_outer_join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    wide_outer_join_view_schema_with_keys(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        &NO_KEY_EXPRS,
        output_columns,
    )
}

/// The schema of a wide outer join output with computed join keys.
#[allow(clippy::too_many_arguments)]
pub fn wide_outer_join_view_schema_with_keys(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    if left_primary_keys.is_empty() || right_primary_keys.is_empty() {
        return Err(report!(
            "an outer join view needs primary keys on both sources"
        ));
    }
    let mut fields = Vec::new();
    for (index, key) in join_keys.iter().enumerate() {
        let computed = key_exprs.left.get(index).filter(|expr| !expr.is_empty());
        let (data_type, nullable) = match computed {
            // A computed key is typed by its expression.
            Some(expr) => expression_type(left_schema, expr)?,
            None => {
                let field = left_schema.field_with_name(key)?;
                (field.data_type().clone(), field.is_nullable())
            }
        };
        fields.push(Arc::new(Field::new(key, data_type, nullable)));
    }
    fields.extend(wide_output_fields_with(
        left_schema,
        right_schema,
        output_columns,
        true,
        true,
    )?);
    for key in left_primary_keys {
        let field = left_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            left_pk_alias(key),
            field.data_type().clone(),
            true,
        )));
    }
    for key in right_primary_keys {
        let field = right_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            right_pk_alias(key),
            field.data_type().clone(),
            true,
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

/// The schema of a wide `LEFT JOIN` view whose MV also materializes the
/// non-null row identity column ([`IVM_PAIR_IDENTITY_COLUMN`]): a derived
/// step a consumer reads as a keyed source.  A left join keeps every left
/// row, so the left identities stay non-null while the right ones may be
/// NULL.
#[allow(clippy::too_many_arguments)]
pub fn wide_left_join_view_schema_with_identity(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    wide_left_join_view_schema_with_identity_and_keys(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        &NO_KEY_EXPRS,
        output_columns,
    )
}

/// The schema of a wide `LEFT JOIN` view with the row identity column and
/// computed join keys.
#[allow(clippy::too_many_arguments)]
pub fn wide_left_join_view_schema_with_identity_and_keys(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    if left_primary_keys.is_empty() || right_primary_keys.is_empty() {
        return Err(report!(
            "an outer join view needs primary keys on both sources"
        ));
    }
    let mut fields = Vec::new();
    for (index, key) in join_keys.iter().enumerate() {
        let computed = key_exprs.left.get(index).filter(|expr| !expr.is_empty());
        let (data_type, nullable) = match computed {
            // A computed key is typed by its expression.
            Some(expr) => expression_type(left_schema, expr)?,
            None => {
                let field = left_schema.field_with_name(key)?;
                (field.data_type().clone(), field.is_nullable())
            }
        };
        fields.push(Arc::new(Field::new(key, data_type, nullable)));
    }
    fields.extend(wide_output_fields_with(
        left_schema,
        right_schema,
        output_columns,
        false,
        true,
    )?);
    for key in left_primary_keys {
        let field = left_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            left_pk_alias(key),
            field.data_type().clone(),
            field.is_nullable(),
        )));
    }
    for key in right_primary_keys {
        let field = right_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            right_pk_alias(key),
            field.data_type().clone(),
            true,
        )));
    }
    fields.push(Arc::new(Field::new(
        IVM_PAIR_IDENTITY_COLUMN,
        DataType::Utf8,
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

/// The schema of a wide `FULL JOIN` view whose MV also materializes the
/// non-null row identity column ([`IVM_PAIR_IDENTITY_COLUMN`]): a derived
/// step a consumer reads as a keyed source.  Both sides may be unmatched, so
/// both identity sets are nullable and the identity column alone is the key.
pub fn wide_full_join_view_schema_with_identity(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    wide_full_join_view_schema_with_identity_and_keys(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        &NO_KEY_EXPRS,
        output_columns,
    )
}

/// The schema of a wide `FULL JOIN` view with the row identity column and
/// computed join keys.
#[allow(clippy::too_many_arguments)]
pub fn wide_full_join_view_schema_with_identity_and_keys(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    let base = wide_outer_join_view_schema_with_keys(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        key_exprs,
        output_columns,
    )?;
    // The common key carries the left key, which is NULL on a right-only row.
    let base = if join_keys.is_empty() {
        base
    } else {
        nullable_join_key_schema(&base, join_keys.len())
    };
    let mut fields = base.fields().iter().map(Arc::clone).collect::<Vec<_>>();
    // The base ends with the kinds and epoch columns; insert the identity
    // before them.
    let split = fields.len().saturating_sub(2);
    let mut identity =
        vec![
            Arc::new(Field::new(IVM_PAIR_IDENTITY_COLUMN, DataType::Utf8, false))
                as Arc<Field>,
        ];
    identity.append(&mut fields.split_off(split));
    fields.append(&mut identity);
    Ok(Arc::new(Schema::new(fields)))
}

/// The schema of a [`MultiLookupJoinView`] output.  Left fields keep their
/// nullability (including nullable base keys), every right field is nullable,
/// and the row kind/epoch columns follow.
pub fn multi_lookup_join_mv_schema_for(
    left_schema: &Schema,
    right_schemas: &[SchemaRef],
    left_primary_keys: &[String],
    join_keys: &[String],
    output_columns: &[MultiLookupColumn],
) -> Result<SchemaRef> {
    if left_primary_keys.is_empty() {
        return Err(report!(
            "a multi lookup view needs primary keys on the left source"
        ));
    }
    for key in join_keys {
        left_schema.field_with_name(key).map_err(|_| {
            report!("multi lookup join key {key} is not in the left source")
        })?;
    }
    let mut names = std::collections::HashSet::new();
    let mut fields = Vec::with_capacity(output_columns.len() + 2);
    for column in output_columns {
        let schema = match column.source {
            0 => left_schema,
            source => right_schemas
                .get(source - 1)
                .map(|schema| schema.as_ref())
                .ok_or_else(|| {
                    report!("multi lookup column {} has no right source", column.name)
                })?,
        };
        let field = schema.field_with_name(&column.column).map_err(|_| {
            report!("multi lookup column {} is not in its source", column.column)
        })?;
        if !names.insert(column.name.clone()) {
            return Err(report!(
                "multi lookup column {} is materialized twice",
                column.name
            ));
        }
        // A left payload keeps the source field's nullability; a right
        // payload is nullable because the base row may not match.  The base
        // key may itself be nullable (a NULL-keyed group), so forcing a
        // primary-key payload non-nullable would make the fused chain's
        // schema disagree with the two-step lookup it replaces.
        let nullable = column.source != 0 || field.is_nullable();
        fields.push(Arc::new(Field::new(
            column.name.clone(),
            field.data_type().clone(),
            nullable,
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

/// The schema of a wide [`LookupJoinView`] output: the left fields keep their
/// nullability and the right fields are nullable (NULL without a match).
pub fn wide_lookup_join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    if left_primary_keys.is_empty() {
        return Err(report!(
            "a lookup join view needs primary keys on the left source"
        ));
    }
    let mut fields = Vec::new();
    for (index, key) in join_keys.iter().enumerate() {
        let computed = key_exprs.left.get(index).filter(|expr| !expr.is_empty());
        let (data_type, nullable) = match computed {
            // A computed key is typed by its expression.
            Some(expr) => expression_type(left_schema, expr)?,
            None => {
                let field = left_schema.field_with_name(key)?;
                (field.data_type().clone(), field.is_nullable())
            }
        };
        fields.push(Arc::new(Field::new(key, data_type, nullable)));
    }
    fields.extend(wide_output_fields_with(
        left_schema,
        right_schema,
        output_columns,
        false,
        true,
    )?);
    for key in left_primary_keys {
        // A primary key that is already one of the join keys is materialized
        // once, as that key column (the runtime projection does the same).
        if join_keys.contains(key) {
            continue;
        }
        let field = left_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            key,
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

/// The schema of a wide append-only [`JoinView`] output: the join keys, the
/// wide output columns and the epoch.
pub fn wide_join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    join_keys: &[String],
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    wide_join_view_schema_with_keys(
        left_schema,
        right_schema,
        join_keys,
        &NO_KEY_EXPRS,
        output_columns,
    )
}

/// The schema of a wide append-only [`JoinView`] output with computed keys.
pub fn wide_join_view_schema_with_keys(
    left_schema: &Schema,
    right_schema: &Schema,
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    let mut fields = Vec::new();
    for (index, key) in join_keys.iter().enumerate() {
        let data_type = join_key_type(left_schema, join_keys, key_exprs, index)?;
        // A strict inner join never matches a NULL key, but a null-safe join
        // does, and a left source that is itself an internal view may carry
        // NULL key values.  Keep the source nullability so the output schema
        // accepts both.
        let nullable = join_key_nullable(left_schema, key, key_exprs, index)?;
        fields.push(Arc::new(Field::new(key, data_type, nullable)));
    }
    fields.extend(wide_output_fields(
        left_schema,
        right_schema,
        output_columns,
    )?);
    fields.push(Arc::new(Field::new(
        IVM_EPOCH_COLUMN,
        DataType::Int64,
        false,
    )));
    Ok(Arc::new(Schema::new(fields)))
}

/// The nullability of a join key projected from the left schema.
fn join_key_nullable(
    left_schema: &Schema,
    key: &str,
    key_exprs: &JoinKeyExprs,
    index: usize,
) -> Result<bool> {
    match key_exprs.left.get(index).filter(|expr| !expr.is_empty()) {
        Some(expr) => Ok(expression_type(left_schema, expr)?.1),
        None => Ok(left_schema
            .field_with_name(key)
            .map(|field| field.is_nullable())
            .unwrap_or(true)),
    }
}

/// The schema of a wide keyed [`JoinView`] or [`CrossJoinView`] output: the
/// join keys, the wide output columns, both row identities, the row kind and
/// the epoch.
pub fn wide_keyed_join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    wide_keyed_join_view_schema_with_keys(
        left_schema,
        right_schema,
        left_primary_keys,
        right_primary_keys,
        join_keys,
        &NO_KEY_EXPRS,
        output_columns,
    )
}

/// The schema of a wide keyed [`JoinView`] output with computed join keys.
pub fn wide_keyed_join_view_schema_with_keys(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    output_columns: &[JoinOutputColumn],
) -> Result<SchemaRef> {
    if left_primary_keys.is_empty() || right_primary_keys.is_empty() {
        return Err(report!(
            "a keyed join view needs primary keys on both sources"
        ));
    }
    let mut fields = Vec::new();
    for (index, key) in join_keys.iter().enumerate() {
        let data_type = join_key_type(left_schema, join_keys, key_exprs, index)?;
        let nullable = join_key_nullable(left_schema, key, key_exprs, index)?;
        fields.push(Arc::new(Field::new(key, data_type, nullable)));
    }
    fields.extend(wide_output_fields(
        left_schema,
        right_schema,
        output_columns,
    )?);
    for key in left_primary_keys {
        let field = left_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            left_pk_alias(key),
            field.data_type().clone(),
            field.is_nullable(),
        )));
    }
    for key in right_primary_keys {
        let field = right_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            right_pk_alias(key),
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

/// Which nullability an outer pair-keyed join keeps.
#[derive(Clone, Copy, PartialEq, Eq)]
enum JoinSchema {
    Inner,
    Left,
    Full,
}

#[allow(clippy::too_many_arguments)]
fn keyed_join_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    left_value: &str,
    right_value: &str,
    outer: JoinSchema,
) -> Result<SchemaRef> {
    if left_primary_keys.is_empty() || right_primary_keys.is_empty() {
        return Err(report!(
            "a keyed join view needs primary keys on both sources"
        ));
    }
    let mut fields = Vec::new();
    for (index, key) in join_keys.iter().enumerate() {
        let data_type = join_key_type(left_schema, join_keys, key_exprs, index)?;
        let nullable = match key_exprs.left.get(index).filter(|expr| !expr.is_empty()) {
            Some(expr) => expression_type(left_schema, expr)?.1,
            None => left_schema
                .field_with_name(key)
                .map(|field| field.is_nullable())
                .unwrap_or(true),
        };
        fields.push(Arc::new(Field::new(
            key,
            data_type,
            outer != JoinSchema::Inner || nullable,
        )));
    }
    fields.push(Arc::new(Field::new(
        "left_value",
        field_type(left_schema, left_value)?,
        outer != JoinSchema::Inner
            || left_schema
                .field_with_name(left_value)
                .map(|field| field.is_nullable())
                .unwrap_or(true),
    )));
    fields.push(Arc::new(Field::new(
        "right_value",
        field_type(right_schema, right_value)?,
        outer != JoinSchema::Inner
            || right_schema
                .field_with_name(right_value)
                .map(|field| field.is_nullable())
                .unwrap_or(true),
    )));
    for key in left_primary_keys {
        let field = left_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            left_pk_alias(key),
            field.data_type().clone(),
            outer != JoinSchema::Inner || field.is_nullable(),
        )));
    }
    for key in right_primary_keys {
        let field = right_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            right_pk_alias(key),
            field.data_type().clone(),
            outer != JoinSchema::Inner || field.is_nullable(),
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

/// A `LEFT JOIN` view over two keyed sources: every left row with all of its
/// matching right rows, or a NULL-padded pair when nothing matches.
///
/// The output is keyed by the pair of row identities; a refresh rewrites the
/// affected left rows wholesale (all of their pairs), so a right change only
/// touches the left rows that reference it.
#[derive(Debug, Clone)]
pub struct LeftJoinView {
    /// Whether the MV materializes the non-null row identity column.
    pub identity_column: bool,
    /// The view id.
    pub view_id: String,
    /// The left source (keyed/upsert).
    pub left: IvmTable,
    /// The right source (keyed/upsert).
    pub right: IvmTable,
    /// The output table, keyed by both row identities.
    pub output: IvmTable,
    /// The equi-join keys, present in both sources.
    pub join_keys: Vec<String>,
    /// The right source's key columns when they differ from the left ones;
    /// empty means the keys share their names.
    pub right_keys: Vec<String>,
    /// The rendered key expressions, aligned with `join_keys`; an empty
    /// entry means that key is a plain column of that side.
    pub key_exprs: JoinKeyExprs,
    /// The payload column of the left source.
    pub left_value: String,
    /// The payload column of the right source.
    pub right_value: String,
    /// The wide output columns; empty means the compact payload shape.
    pub output_columns: Vec<JoinOutputColumn>,
    /// An optional filter the contributing left rows must satisfy.
    pub left_filter: Option<String>,
    /// An optional filter the contributing right rows must satisfy.
    pub right_filter: Option<String>,
    /// Whether a NULL join key matches another NULL join key
    /// (`IS NOT DISTINCT FROM` keys).
    pub null_safe: bool,
}

impl LeftJoinView {
    pub fn new(
        view_id: impl Into<String>,
        left: IvmTable,
        right: IvmTable,
        output: IvmTable,
        join_key: impl Into<String>,
        left_value: impl Into<String>,
        right_value: impl Into<String>,
    ) -> Self {
        Self::new_with_join_keys(
            view_id,
            left,
            right,
            output,
            vec![join_key.into()],
            left_value,
            right_value,
        )
    }

    /// A new view over several equi-join keys.
    pub fn new_with_join_keys(
        view_id: impl Into<String>,
        left: IvmTable,
        right: IvmTable,
        output: IvmTable,
        join_keys: Vec<String>,
        left_value: impl Into<String>,
        right_value: impl Into<String>,
    ) -> Self {
        Self {
            identity_column: false,
            view_id: view_id.into(),
            left,
            right,
            output,
            join_keys,
            right_keys: Vec::new(),
            key_exprs: JoinKeyExprs::default(),
            left_value: left_value.into(),
            right_value: right_value.into(),
            output_columns: Vec::new(),
            left_filter: None,
            right_filter: None,
            null_safe: false,
        }
    }

    /// Only left rows matching `filter` contribute to the view.
    pub fn with_left_filter(mut self, filter: impl Into<String>) -> Self {
        self.left_filter = Some(filter.into());
        self
    }

    /// Only right rows matching `filter` contribute to the view.
    pub fn with_right_filter(mut self, filter: impl Into<String>) -> Self {
        self.right_filter = Some(filter.into());
        self
    }

    /// Match NULL join keys with NULL join keys (`IS NOT DISTINCT FROM`).
    pub fn with_null_safe(mut self, null_safe: bool) -> Self {
        self.null_safe = null_safe;
        self
    }

    /// The right source's join keys when they differ from the left ones.
    pub fn with_right_keys(mut self, right_keys: Vec<String>) -> Self {
        self.right_keys = right_keys;
        self
    }

    /// Materialize a wide output instead of the single payload per side.
    pub fn with_output_columns(mut self, output_columns: Vec<JoinOutputColumn>) -> Self {
        self.output_columns = output_columns;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::LeftJoin {
            view_id: self.view_id.clone(),
            left_table_id: self.left.table_id.clone(),
            right_table_id: self.right.table_id.clone(),
            output_table_id: self.output.table_id.clone(),
            join_keys: self.join_keys.clone(),
            right_keys: self.right_keys.clone(),
            key_exprs: self.key_exprs.clone(),
            left_value: self.left_value.clone(),
            right_value: self.right_value.clone(),
            output_columns: self.output_columns.clone(),
            payload_names: Vec::new(),
            identity_column: self.identity_column,
            left_filter: self.left_filter.clone(),
            right_filter: self.right_filter.clone(),
            null_safe: self.null_safe,
        }
    }
}

/// A `FULL JOIN` view over two keyed sources: the matching pairs plus the
/// unmatched rows of either side (NULL-padded).
#[derive(Debug, Clone)]
pub struct FullJoinView {
    /// Whether the MV materializes the non-null row identity column.
    pub identity_column: bool,
    /// The view id.
    pub view_id: String,
    /// The left source (keyed/upsert).
    pub left: IvmTable,
    /// The right source (keyed/upsert).
    pub right: IvmTable,
    /// The output table, keyed by both row identities.
    pub output: IvmTable,
    /// The equi-join keys, present in both sources.
    pub join_keys: Vec<String>,
    /// The right source's key columns when they differ from the left ones;
    /// empty means the keys share their names.
    pub right_keys: Vec<String>,
    /// The rendered key expressions, aligned with `join_keys`; an empty
    /// entry means that key is a plain column of that side.
    pub key_exprs: JoinKeyExprs,
    /// The payload column of the left source.
    pub left_value: String,
    /// The payload column of the right source.
    pub right_value: String,
    /// The wide output columns; empty means the compact payload shape.
    pub output_columns: Vec<JoinOutputColumn>,
    /// An optional filter the contributing left rows must satisfy.
    pub left_filter: Option<String>,
    /// An optional filter the contributing right rows must satisfy.
    pub right_filter: Option<String>,
    /// Whether a NULL join key matches another NULL join key
    /// (`IS NOT DISTINCT FROM` keys).
    pub null_safe: bool,
}

impl FullJoinView {
    pub fn new(
        view_id: impl Into<String>,
        left: IvmTable,
        right: IvmTable,
        output: IvmTable,
        join_key: impl Into<String>,
        left_value: impl Into<String>,
        right_value: impl Into<String>,
    ) -> Self {
        Self::new_with_join_keys(
            view_id,
            left,
            right,
            output,
            vec![join_key.into()],
            left_value,
            right_value,
        )
    }

    /// A new view over several equi-join keys.
    pub fn new_with_join_keys(
        view_id: impl Into<String>,
        left: IvmTable,
        right: IvmTable,
        output: IvmTable,
        join_keys: Vec<String>,
        left_value: impl Into<String>,
        right_value: impl Into<String>,
    ) -> Self {
        Self {
            identity_column: false,
            view_id: view_id.into(),
            left,
            right,
            output,
            join_keys,
            right_keys: Vec::new(),
            key_exprs: JoinKeyExprs::default(),
            left_value: left_value.into(),
            right_value: right_value.into(),
            output_columns: Vec::new(),
            left_filter: None,
            right_filter: None,
            null_safe: false,
        }
    }

    fn parts(&self) -> PairJoin<'_> {
        PairJoin {
            join_keys: &self.join_keys,
            right_keys: &self.right_keys,
            key_exprs: &self.key_exprs,
            left_value: &self.left_value,
            right_value: &self.right_value,
            output_columns: &self.output_columns,
            left_primary_keys: &self.left.primary_keys,
            right_primary_keys: &self.right.primary_keys,
            left_table: &self.left,
            right_table: &self.right,
            pair_filter: None,
            identity_column: self.identity_column,
            null_safe: self.null_safe,
        }
    }

    /// Materialize a wide output instead of the single payload per side.
    pub fn with_output_columns(mut self, output_columns: Vec<JoinOutputColumn>) -> Self {
        self.output_columns = output_columns;
        self
    }

    /// The right source's join keys when they differ from the left ones.
    pub fn with_right_keys(mut self, right_keys: Vec<String>) -> Self {
        self.right_keys = right_keys;
        self
    }

    /// Only left rows matching `filter` contribute to the view.
    pub fn with_left_filter(mut self, filter: impl Into<String>) -> Self {
        self.left_filter = Some(filter.into());
        self
    }

    /// Only right rows matching `filter` contribute to the view.
    pub fn with_right_filter(mut self, filter: impl Into<String>) -> Self {
        self.right_filter = Some(filter.into());
        self
    }

    /// Match NULL join keys with NULL join keys (`IS NOT DISTINCT FROM`).
    pub fn with_null_safe(mut self, null_safe: bool) -> Self {
        self.null_safe = null_safe;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::FullJoin {
            identity_column: self.identity_column,
            view_id: self.view_id.clone(),
            left_table_id: self.left.table_id.clone(),
            right_table_id: self.right.table_id.clone(),
            output_table_id: self.output.table_id.clone(),
            join_keys: self.join_keys.clone(),
            right_keys: self.right_keys.clone(),
            key_exprs: self.key_exprs.clone(),
            left_value: self.left_value.clone(),
            right_value: self.right_value.clone(),
            output_columns: self.output_columns.clone(),
            payload_names: Vec::new(),
            left_filter: self.left_filter.clone(),
            right_filter: self.right_filter.clone(),
            null_safe: self.null_safe,
        }
    }
}

/// A `CROSS JOIN` view over two keyed sources.
///
/// The output is keyed by both row identities; a refresh rewrites the pairs of
/// the identities that changed on either side.
#[derive(Debug, Clone)]
pub struct CrossJoinView {
    /// The view id.
    pub view_id: String,
    /// The left source table (keyed).
    pub left: IvmTable,
    /// The right source table (keyed).
    pub right: IvmTable,
    /// The output table, keyed by both row identities.
    pub output: IvmTable,
    /// The payload column of the left source.
    pub left_value: String,
    /// The payload column of the right source.
    pub right_value: String,
    /// An optional filter the contributing left rows must satisfy.
    pub left_filter: Option<String>,
    /// An optional filter the contributing right rows must satisfy.
    pub right_filter: Option<String>,
    /// An optional filter over the joined pair's payload columns
    /// (`left_value` / `right_value`); cross-side predicates.
    pub pair_filter: Option<String>,
    /// The wide output columns; empty means the compact payload shape.
    pub output_columns: Vec<JoinOutputColumn>,
}

impl CrossJoinView {
    pub fn new(
        view_id: impl Into<String>,
        left: IvmTable,
        right: IvmTable,
        output: IvmTable,
        left_value: impl Into<String>,
        right_value: impl Into<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            left,
            right,
            output,
            left_value: left_value.into(),
            right_value: right_value.into(),
            output_columns: Vec::new(),
            left_filter: None,
            right_filter: None,
            pair_filter: None,
        }
    }

    /// Only left rows matching `filter` contribute to the view.
    pub fn with_left_filter(mut self, filter: impl Into<String>) -> Self {
        self.left_filter = Some(filter.into());
        self
    }

    /// Only right rows matching `filter` contribute to the view.
    pub fn with_right_filter(mut self, filter: impl Into<String>) -> Self {
        self.right_filter = Some(filter.into());
        self
    }

    /// Materialize a wide output instead of the single payload per side.
    pub fn with_output_columns(mut self, output_columns: Vec<JoinOutputColumn>) -> Self {
        self.output_columns = output_columns;
        self
    }

    /// Only joined pairs matching `filter` (over `left_value` /
    /// `right_value`) contribute to the view.
    pub fn with_pair_filter(mut self, filter: impl Into<String>) -> Self {
        self.pair_filter = Some(filter.into());
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::CrossJoin {
            view_id: self.view_id.clone(),
            left_table_id: self.left.table_id.clone(),
            right_table_id: self.right.table_id.clone(),
            output_table_id: self.output.table_id.clone(),
            left_value: self.left_value.clone(),
            right_value: self.right_value.clone(),
            output_columns: self.output_columns.clone(),
            payload_names: Vec::new(),
            left_filter: self.left_filter.clone(),
            right_filter: self.right_filter.clone(),
            pair_filter: self.pair_filter.clone(),
        }
    }

    fn parts(&self) -> PairJoin<'_> {
        PairJoin {
            join_keys: &[],
            right_keys: &[],
            key_exprs: &NO_KEY_EXPRS,
            left_value: &self.left_value,
            right_value: &self.right_value,
            output_columns: &self.output_columns,
            left_primary_keys: &self.left.primary_keys,
            right_primary_keys: &self.right.primary_keys,
            left_table: &self.left,
            right_table: &self.right,
            pair_filter: self.pair_filter.as_deref(),
            identity_column: false,
            null_safe: false,
        }
    }
}

/// A `LEFT JOIN` lookup view: every left row with the right row its join keys
/// reference (or NULL).
///
/// The right source must be keyed by the join keys, so a left row has at most
/// one match and the output is keyed by the left primary keys; a right change
/// recomputes the left rows that reference it.
#[derive(Debug, Clone)]
pub struct LookupJoinView {
    /// The view id.
    pub view_id: String,
    /// The left source (keyed/upsert).
    pub left: IvmTable,
    /// The right source, keyed by the join keys.
    pub right: IvmTable,
    /// The output table, keyed by the left primary keys.
    pub output: IvmTable,
    /// The left equi-join keys; the output key columns.
    pub join_keys: Vec<String>,
    /// The right equi-join keys, parallel to [`Self::join_keys`]; empty means
    /// the keys share their names with the left side.
    pub right_keys: Vec<String>,
    /// The rendered key expressions, aligned with [`Self::join_keys`]; an
    /// empty entry means that key is a plain column of that side.
    pub key_exprs: JoinKeyExprs,
    /// An optional filter the contributing left rows must satisfy.
    pub left_filter: Option<String>,
    /// An optional filter the referenced right rows must satisfy; a left row
    /// whose match is filtered out keeps NULLs.
    pub right_filter: Option<String>,
    /// The payload column of the left source.
    pub left_value: String,
    /// The payload column of the right source.
    pub right_value: String,
    /// The wide output columns; empty means the compact payload shape.
    pub output_columns: Vec<JoinOutputColumn>,
    /// Optional keyed output state table (same schema and keys as the output).
    pub state: Option<IvmTable>,
}

/// A keyed left source joined to several unique right sources with one shared
/// join-key index.  This is the fused form of a chain of 1:1 lookup joins.
#[derive(Debug, Clone)]
pub struct MultiLookupJoinView {
    /// The view id.
    pub view_id: String,
    /// The left source (keyed/upsert).
    pub left: IvmTable,
    /// The right sources and their optional filters.
    pub rights: Vec<(IvmTable, Option<String>)>,
    /// The materialized output.
    pub mv: IvmTable,
    /// The join keys, shared by every right source.
    pub join_keys: Vec<String>,
    /// The output columns: source 0 is the left, source `i + 1` is `rights[i]`.
    pub output_columns: Vec<MultiLookupColumn>,
}

impl MultiLookupJoinView {
    fn to_spec(&self) -> ViewSpec {
        ViewSpec::MultiLookupJoin {
            view_id: self.view_id.clone(),
            left_table_id: self.left.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            join_keys: self.join_keys.clone(),
            rights: self
                .rights
                .iter()
                .map(|(table, filter)| MultiLookupRight {
                    table_id: table.table_id.clone(),
                    filter: filter.clone(),
                })
                .collect(),
            output_columns: self.output_columns.clone(),
        }
    }
}

impl LookupJoinView {
    pub fn new(
        view_id: impl Into<String>,
        left: IvmTable,
        right: IvmTable,
        output: IvmTable,
        join_key: impl Into<String>,
        left_value: impl Into<String>,
        right_value: impl Into<String>,
    ) -> Self {
        Self::new_with_join_keys(
            view_id,
            left,
            right,
            output,
            vec![join_key.into()],
            left_value,
            right_value,
        )
    }

    /// A new view over several equi-join keys (the right primary keys).
    pub fn new_with_join_keys(
        view_id: impl Into<String>,
        left: IvmTable,
        right: IvmTable,
        output: IvmTable,
        join_keys: Vec<String>,
        left_value: impl Into<String>,
        right_value: impl Into<String>,
    ) -> Self {
        Self {
            view_id: view_id.into(),
            left,
            right,
            output,
            join_keys,
            right_keys: Vec::new(),
            key_exprs: JoinKeyExprs::default(),
            left_filter: None,
            right_filter: None,
            left_value: left_value.into(),
            right_value: right_value.into(),
            output_columns: Vec::new(),
            state: None,
        }
    }

    /// Attach the keyed state table that mirrors the lookup output.
    pub fn with_state(mut self, state: IvmTable) -> Self {
        self.state = Some(state);
        self
    }

    /// The right-side key names the lookup is by: a computed key is
    /// materialized under a hidden name, so a right key that renders to a
    /// plain column of the right source reads through that column.
    pub fn lookup_right_key_names(&self) -> Vec<String> {
        self.right_join_keys()
            .iter()
            .enumerate()
            .map(|(index, key)| {
                match self
                    .key_exprs
                    .right
                    .get(index)
                    .filter(|expr| !expr.is_empty())
                    .filter(|expr| self.right.schema.field_with_name(expr).is_ok())
                {
                    Some(expr) => expr.clone(),
                    None => key.clone(),
                }
            })
            .collect()
    }

    /// The right-side join keys: [`Self::right_keys`] or, when empty, the
    /// left key names.
    pub fn right_join_keys(&self) -> &[String] {
        if self.right_keys.is_empty() {
            &self.join_keys
        } else {
            &self.right_keys
        }
    }

    /// Only left rows matching `filter` contribute to the view.
    pub fn with_left_filter(mut self, filter: impl Into<String>) -> Self {
        self.left_filter = Some(filter.into());
        self
    }

    /// Only referenced right rows matching `filter` contribute to the view;
    /// a left row whose match is filtered out keeps NULLs.
    pub fn with_right_filter(mut self, filter: impl Into<String>) -> Self {
        self.right_filter = Some(filter.into());
        self
    }

    /// The right source's join keys when they differ from the left ones.
    pub fn with_right_keys(mut self, right_keys: Vec<String>) -> Self {
        self.right_keys = right_keys;
        self
    }

    /// Materialize a wide output instead of the single payload per side.
    pub fn with_output_columns(mut self, output_columns: Vec<JoinOutputColumn>) -> Self {
        self.output_columns = output_columns;
        self
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::LookupJoin {
            view_id: self.view_id.clone(),
            left_table_id: self.left.table_id.clone(),
            right_table_id: self.right.table_id.clone(),
            output_table_id: self.output.table_id.clone(),
            join_keys: self.join_keys.clone(),
            right_keys: self.right_keys.clone(),
            key_exprs: self.key_exprs.clone(),
            left_filter: self.left_filter.clone(),
            right_filter: self.right_filter.clone(),
            left_value: self.left_value.clone(),
            right_value: self.right_value.clone(),
            output_columns: self.output_columns.clone(),
            payload_names: Vec::new(),
            state_table_id: self.state.as_ref().map(|state| state.table_id.clone()),
        }
    }
}

/// The schema of a [`LookupJoinView`] output: the join keys, the left payload,
/// the (nullable) right payload, the left primary keys, the row kind and the
/// epoch.
pub fn lookup_join_view_schema_for(
    left_schema: &Schema,
    right_schema: &Schema,
    left_primary_keys: &[String],
    right_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    left_value: &str,
    right_value: &str,
) -> Result<SchemaRef> {
    if left_primary_keys.is_empty() || right_primary_keys.is_empty() {
        return Err(report!(
            "a lookup join view needs primary keys on both sources"
        ));
    }
    let mut fields = Vec::new();
    for (index, key) in join_keys.iter().enumerate() {
        let computed = key_exprs.left.get(index).filter(|expr| !expr.is_empty());
        let (data_type, nullable) = match computed {
            // A computed key is typed by its expression.
            Some(expr) => expression_type(left_schema, expr)?,
            None => {
                let field = left_schema.field_with_name(key)?;
                (field.data_type().clone(), field.is_nullable())
            }
        };
        fields.push(Arc::new(Field::new(key, data_type, nullable)));
    }
    let left_field = left_schema.field_with_name(left_value)?;
    fields.push(Arc::new(Field::new(
        "left_value",
        left_field.data_type().clone(),
        left_field.is_nullable(),
    )));
    fields.push(Arc::new(Field::new(
        "right_value",
        field_type(right_schema, right_value)?,
        true,
    )));
    for key in left_primary_keys {
        // A primary key that is already one of the join keys is materialized
        // once, as that key column.
        if join_keys.contains(key) {
            continue;
        }
        let field = left_schema.field_with_name(key)?;
        fields.push(Arc::new(Field::new(
            key,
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

/// The `LEFT JOIN` projection of a lookup view: the left rows with their
/// referenced right payload (NULL without a match), plus the left identities.
fn lookup_join_projection(
    left: DataFrame,
    right: DataFrame,
    view: &LookupJoinView,
) -> Result<DataFrame> {
    let wide = !view.output_columns.is_empty();
    let context = refresh_session_local();
    let mut left_columns = join_side_key_columns(
        &context,
        left.schema(),
        &view.join_keys,
        &view.key_exprs.left,
        &[],
        JoinSide::Left,
    )?;
    if wide {
        for column in view
            .output_columns
            .iter()
            .filter(|column| column.side == JoinSide::Left)
        {
            left_columns.push(
                col(column.column.as_str())
                    .alias(join_side_alias(JoinSide::Left, &column.name)),
            );
        }
    } else {
        left_columns.push(col(view.left_value.as_str()).alias("left_value"));
    }
    for key in &view.left.primary_keys {
        // The key column already carries a primary key that is one of the
        // join keys; projecting it twice is invalid.
        if view.join_keys.contains(key) {
            continue;
        }
        left_columns.push(col(key.as_str()));
    }
    let left = left.select(left_columns)?;

    let mut right_columns = join_side_key_columns(
        &context,
        right.schema(),
        &view.join_keys,
        &view.key_exprs.right,
        view.right_join_keys(),
        JoinSide::Right,
    )?;
    if wide {
        for column in view
            .output_columns
            .iter()
            .filter(|column| column.side == JoinSide::Right)
        {
            right_columns.push(
                col(column.column.as_str())
                    .alias(join_side_alias(JoinSide::Right, &column.name)),
            );
        }
    } else {
        right_columns.push(col(view.right_value.as_str()).alias("right_value"));
    }
    let right = right.select(right_columns)?;

    let key_names = view
        .join_keys
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let right_key_names = view
        .join_keys
        .iter()
        .map(|key| format!("__right_{key}"))
        .collect::<Vec<_>>();
    let right_key_refs = right_key_names
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let joined = left.join(right, JoinType::Left, &key_names, &right_key_refs, None)?;
    if !wide {
        return Ok(joined);
    }
    let mut output = view
        .join_keys
        .iter()
        .map(|key| col(key.as_str()))
        .collect::<Vec<_>>();
    for column in &view.output_columns {
        output.push(
            col(join_side_alias(column.side, &column.name).as_str())
                .alias(column.name.as_str()),
        );
    }
    // A primary key that is also a join key is materialized once, as the key.
    for key in &view.left.primary_keys {
        if view.join_keys.contains(key) {
            continue;
        }
        output.push(col(key.as_str()));
    }
    Ok(joined.select(output)?)
}

/// The output columns of a lookup join, as expressions over the joined frame.
fn lookup_join_output_columns(view: &LookupJoinView) -> Vec<Expr> {
    let mut output = view
        .join_keys
        .iter()
        .map(|key| col(key.as_str()))
        .collect::<Vec<_>>();
    if view.output_columns.is_empty() {
        output.push(col("left_value"));
        output.push(col("right_value"));
    } else {
        output.extend(
            view.output_columns
                .iter()
                .map(|column| col(column.name.as_str())),
        );
    }
    // A primary key that is also a join key is materialized once, as the key.
    output.extend(
        view.left
            .primary_keys
            .iter()
            .filter(|key| !view.join_keys.contains(key))
            .map(|key| col(key.as_str())),
    );
    output
}

/// Validate that a full join view can be maintained.
fn validate_full_join_view(view: &FullJoinView) -> Result<()> {
    let left = LeftJoinView {
        identity_column: false,
        view_id: view.view_id.clone(),
        left: view.left.clone(),
        right: view.right.clone(),
        output: view.output.clone(),
        join_keys: view.join_keys.clone(),
        right_keys: view.right_keys.clone(),
        key_exprs: view.key_exprs.clone(),
        left_value: view.left_value.clone(),
        right_value: view.right_value.clone(),
        output_columns: view.output_columns.clone(),
        left_filter: view.left_filter.clone(),
        right_filter: view.right_filter.clone(),
        null_safe: view.null_safe,
    };
    validate_left_join_view(&left)
}

/// Validate that a cross join view can be maintained.
fn validate_cross_join_view(view: &CrossJoinView) -> Result<()> {
    for (side, table, value) in [
        ("left", &view.left, &view.left_value),
        ("right", &view.right, &view.right_value),
    ] {
        if table.primary_keys.is_empty() {
            return Err(report!(
                "cross join view {}: the {side} source needs a primary key",
                view.view_id
            ));
        }
        for key in &table.primary_keys {
            let field = table.schema.field_with_name(key).map_err(|_| {
                report!(
                    "cross join view {}: {side} key column {key} is not in the source",
                    view.view_id
                )
            })?;
            if field.is_nullable() {
                return Err(report!(
                    "cross join view {}: {side} key column {key} must be non-nullable",
                    view.view_id
                ));
            }
        }
        table.schema.field_with_name(value).map_err(|_| {
            report!(
                "cross join view {}: {side} value column {value} is not in the source",
                view.view_id
            )
        })?;
    }
    if !view.output_columns.is_empty() {
        wide_output_fields(&view.left.schema, &view.right.schema, &view.output_columns)?;
    }
    if view.left_filter.is_some() || view.right_filter.is_some() {
        let context = refresh_session_local();
        if let Some(filter) = &view.left_filter {
            parse_filter(&context, &view.left.schema, filter)?;
        }
        if let Some(filter) = &view.right_filter {
            parse_filter(&context, &view.right.schema, filter)?;
        }
    }
    if let Some(filter) = &view.pair_filter {
        if view.output_columns.is_empty() {
            validate_pair_filter(
                &view.left,
                &view.left_value,
                &view.right,
                &view.right_value,
                filter,
            )?;
        } else {
            validate_wide_pair_filter(
                &view.left,
                &view.right,
                &[],
                &[],
                &JoinKeyExprs::default(),
                &view.output_columns,
                filter,
            )?;
        }
    }
    Ok(())
}

/// Validate that a left join view can be maintained.
fn validate_left_join_view(view: &LeftJoinView) -> Result<()> {
    if view.join_keys.is_empty() {
        return Err(report!(
            "left join view {} needs at least one join key",
            view.view_id
        ));
    }
    if view.left.primary_keys.is_empty() || view.right.primary_keys.is_empty() {
        return Err(report!(
            "left join view {} needs primary keys on both sources",
            view.view_id
        ));
    }
    let right_keys = if view.right_keys.is_empty() {
        &view.join_keys
    } else {
        &view.right_keys
    };
    if right_keys.len() != view.join_keys.len() {
        return Err(report!(
            "left join view {}: right_keys must be parallel to join_keys",
            view.view_id
        ));
    }
    for (index, (key, right_key)) in view.join_keys.iter().zip(right_keys).enumerate() {
        // A computed key is materialized by the view, so it needs no source
        // column; a plain key must be one.
        let left_type = match view
            .key_exprs
            .left
            .get(index)
            .filter(|expr| !expr.is_empty())
        {
            Some(expr) => expression_type(&view.left.schema, expr)?.0,
            None => view
                .left
                .schema
                .field_with_name(key)
                .map_err(|_| {
                    report!(
                        "left join view {}: join key {key} is not in the left source",
                        view.view_id
                    )
                })?
                .data_type()
                .clone(),
        };
        let right_type = match view
            .key_exprs
            .right
            .get(index)
            .filter(|expr| !expr.is_empty())
        {
            Some(expr) => expression_type(&view.right.schema, expr)?.0,
            None => view
                .right
                .schema
                .field_with_name(right_key)
                .map_err(|_| {
                    report!(
                        "left join view {}: join key {right_key} is not in the right source",
                        view.view_id
                    )
                })?
                .data_type()
                .clone(),
        };
        if left_type != right_type {
            return Err(report!(
                "left join view {}: join key {key} has different types on the two sources",
                view.view_id
            ));
        }
    }
    for key in view
        .left
        .primary_keys
        .iter()
        .chain(view.right.primary_keys.iter())
    {
        let table = if view.left.primary_keys.contains(key) {
            &view.left
        } else {
            &view.right
        };
        table.schema.field_with_name(key).map_err(|_| {
            report!(
                "left join view {}: key column {key} is not in the source",
                view.view_id
            )
        })?;
    }
    for table in [&view.left, &view.right] {
        if !table.primary_keys.is_empty()
            && table.primary_keys.iter().all(|key| {
                table
                    .schema
                    .field_with_name(key)
                    .is_ok_and(|field| field.is_nullable())
            })
        {
            return Err(report!(
                "left join view {}: source {} needs a non-null key column",
                view.view_id,
                table.table_name
            ));
        }
    }
    if view.output_columns.is_empty() {
        field_type(&view.left.schema, &view.left_value)?;
        field_type(&view.right.schema, &view.right_value)?;
    } else {
        wide_output_fields_with(
            &view.left.schema,
            &view.right.schema,
            &view.output_columns,
            true,
            true,
        )?;
    }
    if view.left_filter.is_some() || view.right_filter.is_some() {
        let context = refresh_session_local();
        if let Some(filter) = &view.left_filter {
            parse_filter(&context, &view.left.schema, filter)?;
        }
        if let Some(filter) = &view.right_filter {
            parse_filter(&context, &view.right.schema, filter)?;
        }
    }
    Ok(())
}

/// The probe view used by the shared keyed join helpers for a left join.
///
/// Left joins have the same source and key shape as an inner join; only the
/// output projection differs.  Keeping this conversion local lets the left
/// join reuse side-state and source-key lookups without duplicating the keyed
/// key encoding.
fn left_join_probe(view: &LeftJoinView) -> JoinView {
    JoinView {
        view_id: view.view_id.clone(),
        left: view.left.clone(),
        right: view.right.clone(),
        output: view.output.clone(),
        join_keys: view.join_keys.clone(),
        right_keys: view.right_keys.clone(),
        key_exprs: view.key_exprs.clone(),
        left_value: view.left_value.clone(),
        right_value: view.right_value.clone(),
        left_filter: view.left_filter.clone(),
        right_filter: view.right_filter.clone(),
        pair_filter: None,
        null_safe: view.null_safe,
        output_columns: view.output_columns.clone(),
        state: None,
    }
}

/// The probe view used by the shared keyed join helpers for a full join.
fn full_join_probe(view: &FullJoinView) -> JoinView {
    JoinView {
        view_id: view.view_id.clone(),
        left: view.left.clone(),
        right: view.right.clone(),
        output: view.output.clone(),
        join_keys: view.join_keys.clone(),
        right_keys: view.right_keys.clone(),
        key_exprs: view.key_exprs.clone(),
        left_value: view.left_value.clone(),
        right_value: view.right_value.clone(),
        left_filter: view.left_filter.clone(),
        right_filter: view.right_filter.clone(),
        pair_filter: None,
        null_safe: view.null_safe,
        output_columns: view.output_columns.clone(),
        state: None,
    }
}

/// The probe view used by the shared keyed join helpers for a lookup join.
fn lookup_join_probe(view: &LookupJoinView) -> JoinView {
    JoinView {
        view_id: view.view_id.clone(),
        left: view.left.clone(),
        right: view.right.clone(),
        output: view.output.clone(),
        join_keys: view.join_keys.clone(),
        right_keys: view.right_keys.clone(),
        key_exprs: view.key_exprs.clone(),
        left_value: view.left_value.clone(),
        right_value: view.right_value.clone(),
        left_filter: view.left_filter.clone(),
        right_filter: view.right_filter.clone(),
        pair_filter: None,
        null_safe: false,
        output_columns: Vec::new(),
        state: view.state.clone(),
    }
}

/// Whether the right join keys are exactly the right primary key.
///
/// When they are, a join-key change is a primary-key change and the CDC delta
/// carries the old key as a delete plus the new key as an insert.  The
/// before-image lookup would only probe keys the delta already contains.
fn join_keys_are_primary_key(join_keys: &[String], primary_keys: &[String]) -> bool {
    join_keys.len() == primary_keys.len()
        && join_keys.iter().all(|key| primary_keys.contains(key))
}

/// The alias of a multi-lookup right column in the join frame.
fn multi_lookup_alias(source: usize, column: &str) -> String {
    format!("__mlj_{source}_{column}")
}

/// Validate that a multi-right lookup join can be maintained.
fn validate_multi_lookup_join_view(view: &MultiLookupJoinView) -> Result<()> {
    if view.join_keys.is_empty() {
        return Err(report!(
            "multi lookup join {} needs join keys",
            view.view_id
        ));
    }
    if view.rights.is_empty() {
        return Err(report!(
            "multi lookup join {} needs at least one right source",
            view.view_id
        ));
    }
    if view.left.primary_keys.is_empty() {
        return Err(report!(
            "multi lookup join {} needs a keyed left source",
            view.view_id
        ));
    }
    for key in &view.join_keys {
        view.left.schema.field_with_name(key).map_err(|_| {
            report!(
                "multi lookup join {}: join key {key} is not in the left source",
                view.view_id
            )
        })?;
    }
    let mut names = std::collections::HashSet::new();
    for column in &view.output_columns {
        if !names.insert(column.name.clone()) {
            return Err(report!(
                "multi lookup join {}: column {} is materialized twice",
                view.view_id,
                column.name
            ));
        }
        let schema = match column.source {
            0 => &view.left.schema,
            source => {
                &view
                    .rights
                    .get(source - 1)
                    .ok_or_else(|| {
                        report!(
                            "multi lookup join {}: column {} has no right source",
                            view.view_id,
                            column.name
                        )
                    })?
                    .0
                    .schema
            }
        };
        schema.field_with_name(&column.column).map_err(|_| {
            report!(
                "multi lookup join {}: column {} is not in source {}",
                view.view_id,
                column.column,
                column.source
            )
        })?;
    }
    for key in &view.join_keys {
        if !view.output_columns.iter().any(|column| {
            column.source == 0 && column.column == *key && column.name == *key
        }) {
            return Err(report!(
                "multi lookup join {}: output must keep join key {key}",
                view.view_id
            ));
        }
    }
    for key in &view.left.primary_keys {
        if !view.output_columns.iter().any(|column| {
            column.source == 0 && column.column == *key && column.name == *key
        }) {
            return Err(report!(
                "multi lookup join {}: output must keep left key {key}",
                view.view_id
            ));
        }
    }
    for (right, filter) in &view.rights {
        if let Some(filter) = filter {
            let context = refresh_session_local();
            parse_filter(&context, &right.schema, filter)?;
        }
        let mut primary = right.primary_keys.clone();
        let mut keys = view.join_keys.clone();
        primary.sort();
        keys.sort();
        if primary != keys {
            return Err(report!(
                "multi lookup join {}: right source {} must be keyed by the join keys",
                view.view_id,
                right.table_name
            ));
        }
    }
    let mut primary = view.left.primary_keys.clone();
    let mut mv_keys = view.mv.primary_keys.clone();
    primary.sort();
    mv_keys.sort();
    if primary != mv_keys {
        return Err(report!(
            "multi lookup join {}: the MV must keep the left primary key",
            view.view_id
        ));
    }
    Ok(())
}

/// The output expressions of a multi-right lookup join over its joined frame.
fn multi_lookup_output_exprs(view: &MultiLookupJoinView) -> Vec<Expr> {
    view.output_columns
        .iter()
        .map(|column| {
            let value = if column.source == 0 {
                col(column.column.as_str())
            } else {
                col(multi_lookup_alias(column.source, &column.column).as_str())
            };
            value.alias(column.name.as_str())
        })
        .collect()
}

/// Left-join every right source onto the left frame and project the output.
fn join_multi_lookup_frames(
    mut left: DataFrame,
    rights: Vec<DataFrame>,
    view: &MultiLookupJoinView,
) -> Result<DataFrame> {
    for (index, right) in rights.into_iter().enumerate() {
        let source = index + 1;
        let mut columns = view
            .join_keys
            .iter()
            .map(|key| col(key.as_str()).alias(multi_lookup_alias(source, key).as_str()))
            .collect::<Vec<_>>();
        let mut selected = std::collections::HashSet::new();
        for column in view
            .output_columns
            .iter()
            .filter(|column| column.source == source)
        {
            if selected.insert(column.column.clone()) {
                columns.push(
                    col(column.column.as_str())
                        .alias(multi_lookup_alias(source, &column.column).as_str()),
                );
            }
        }
        let right = right.select(columns)?;
        let right_keys = view
            .join_keys
            .iter()
            .map(|key| multi_lookup_alias(source, key))
            .collect::<Vec<_>>();
        left = left.join(
            right,
            JoinType::Left,
            &view
                .join_keys
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            &right_keys.iter().map(String::as_str).collect::<Vec<_>>(),
            None,
        )?;
    }
    Ok(left.select(multi_lookup_output_exprs(view))?)
}

/// Validate that a lookup join view can be maintained.
fn validate_lookup_join_view(view: &LookupJoinView) -> Result<()> {
    if view.join_keys.is_empty() {
        return Err(report!(
            "lookup join view {} needs at least one join key",
            view.view_id
        ));
    }
    if let Some(filter) = &view.left_filter {
        let context = refresh_session_local();
        parse_filter(&context, &view.left.schema, filter)?;
    }
    if let Some(filter) = &view.right_filter {
        let context = refresh_session_local();
        parse_filter(&context, &view.right.schema, filter)?;
    }
    if view.left.primary_keys.is_empty() || view.right.primary_keys.is_empty() {
        return Err(report!(
            "lookup join view {} needs primary keys on both sources",
            view.view_id
        ));
    }
    if !view.right_keys.is_empty() && view.right_keys.len() != view.join_keys.len() {
        return Err(report!(
            "lookup join view {}: the right keys must match the join keys",
            view.view_id
        ));
    }
    let mut expected = view.right.primary_keys.clone();
    expected.sort();
    let mut keys = view.lookup_right_key_names();
    keys.sort();
    if expected != keys {
        return Err(report!(
            "lookup join view {}: the right source must be keyed by the join keys",
            view.view_id
        ));
    }
    for (index, key) in view.join_keys.iter().enumerate() {
        // A computed key is materialized by the view, so it needs no source
        // column; a plain key must be one.
        let computed = view
            .key_exprs
            .left
            .get(index)
            .filter(|expr| !expr.is_empty());
        match computed {
            Some(expr) => {
                expression_type(&view.left.schema, expr)?;
            }
            None => {
                view.left.schema.field_with_name(key).map_err(|_| {
                    report!(
                        "lookup join view {}: join key {key} is not in the left source",
                        view.view_id
                    )
                })?;
            }
        }
    }
    for (index, key) in view.right_join_keys().iter().enumerate() {
        let computed = view
            .key_exprs
            .right
            .get(index)
            .filter(|expr| !expr.is_empty());
        match computed {
            Some(expr) => {
                expression_type(&view.right.schema, expr)?;
            }
            None => {
                view.right.schema.field_with_name(key).map_err(|_| {
                    report!(
                        "lookup join view {}: join key {key} is not in the right source",
                        view.view_id
                    )
                })?;
            }
        }
    }
    for key in &view.left.primary_keys {
        view.left.schema.field_with_name(key).map_err(|_| {
            report!(
                "lookup join view {}: key column {key} is not in the left source",
                view.view_id
            )
        })?;
    }
    if view.output_columns.is_empty() {
        field_type(&view.left.schema, &view.left_value)?;
        field_type(&view.right.schema, &view.right_value)?;
    } else {
        wide_output_fields_with(
            &view.left.schema,
            &view.right.schema,
            &view.output_columns,
            false,
            true,
        )?;
    }
    Ok(())
}

/// Validate a pair filter against the payload columns of the two sources.
fn validate_pair_filter(
    left: &IvmTable,
    left_value: &str,
    right: &IvmTable,
    right_value: &str,
    filter: &str,
) -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("left_value", field_type(&left.schema, left_value)?, true),
        Field::new("right_value", field_type(&right.schema, right_value)?, true),
    ]));
    let context = refresh_session_local();
    parse_filter(&context, &schema, filter)?;
    Ok(())
}

/// Validate a pair filter over the joined frame: the join key aliases and the
/// intermediate `__left_*` / `__right_*` payload names the filter references.
fn validate_wide_pair_filter(
    left: &IvmTable,
    right: &IvmTable,
    join_keys: &[String],
    right_keys: &[String],
    key_exprs: &JoinKeyExprs,
    output_columns: &[JoinOutputColumn],
    filter: &str,
) -> Result<()> {
    let mut fields = Vec::with_capacity(join_keys.len() * 2 + output_columns.len());
    for (index, key) in join_keys.iter().enumerate() {
        let left_type = match key_exprs.left.get(index).filter(|expr| !expr.is_empty()) {
            Some(expr) => expression_type(&left.schema, expr)?.0,
            None => field_type(&left.schema, key)?,
        };
        fields.push(Field::new(key.clone(), left_type, true));
        let right_key = right_keys.get(index).unwrap_or(key);
        let right_type = match key_exprs.right.get(index).filter(|expr| !expr.is_empty())
        {
            Some(expr) => expression_type(&right.schema, expr)?.0,
            None => field_type(&right.schema, right_key)?,
        };
        fields.push(Field::new(format!("__right_{key}"), right_type, true));
    }
    for column in output_columns {
        let (schema, alias) = match column.side {
            JoinSide::Left => {
                (&left.schema, join_side_alias(JoinSide::Left, &column.name))
            }
            JoinSide::Right => (
                &right.schema,
                join_side_alias(JoinSide::Right, &column.name),
            ),
        };
        fields.push(Field::new(alias, field_type(schema, &column.column)?, true));
    }
    let schema = Arc::new(Schema::new(fields));
    let context = refresh_session_local();
    parse_filter(&context, &schema, filter)?;
    Ok(())
}

/// Validate that a join view can be maintained.
fn validate_join_view(view: &JoinView) -> Result<()> {
    if view.join_keys.is_empty() {
        return Err(report!(
            "join view {} needs at least one join key",
            view.view_id
        ));
    }
    if view.left_filter.is_some() || view.right_filter.is_some() {
        let context = refresh_session_local();
        if let Some(filter) = &view.left_filter {
            parse_filter(&context, &view.left.schema, filter)?;
        }
        if let Some(filter) = &view.right_filter {
            parse_filter(&context, &view.right.schema, filter)?;
        }
    }
    let right_keys = if view.right_keys.is_empty() {
        &view.join_keys
    } else {
        &view.right_keys
    };
    if right_keys.len() != view.join_keys.len() {
        return Err(report!(
            "join view {}: right_keys must be parallel to join_keys",
            view.view_id
        ));
    }
    if !view.key_exprs.is_empty()
        && (view.key_exprs.left.len() != view.join_keys.len()
            || view.key_exprs.right.len() != view.join_keys.len())
    {
        return Err(report!(
            "join view {}: key_exprs must be parallel to join_keys",
            view.view_id
        ));
    }
    for (index, (key, right_key)) in view.join_keys.iter().zip(right_keys).enumerate() {
        let left_expr = view
            .key_exprs
            .left
            .get(index)
            .filter(|expr| !expr.is_empty());
        let right_expr = view
            .key_exprs
            .right
            .get(index)
            .filter(|expr| !expr.is_empty());
        let left_type = match left_expr {
            Some(expr) => expression_type(&view.left.schema, expr)?.0,
            None => view
                .left
                .schema
                .field_with_name(key)
                .map_err(|_| {
                    report!(
                        "join view {}: join key {key} is not in the left source",
                        view.view_id
                    )
                })?
                .data_type()
                .clone(),
        };
        let right_type = match right_expr {
            Some(expr) => expression_type(&view.right.schema, expr)?.0,
            None => view
                .right
                .schema
                .field_with_name(right_key)
                .map_err(|_| {
                    report!(
                        "join view {}: join key {right_key} is not in the right source",
                        view.view_id
                    )
                })?
                .data_type()
                .clone(),
        };
        if left_type != right_type {
            return Err(report!(
                "join view {}: join key {key} has different types on the two sources",
                view.view_id
            ));
        }
    }
    if view.output_columns.is_empty() {
        field_type(&view.left.schema, &view.left_value)?;
        field_type(&view.right.schema, &view.right_value)?;
    } else {
        wide_output_fields(&view.left.schema, &view.right.schema, &view.output_columns)?;
    }

    if join_is_keyed(view) {
        if view.left.primary_keys.is_empty() || view.right.primary_keys.is_empty() {
            return Err(report!(
                "join view {}: both sources must be keyed, or both append-only",
                view.view_id
            ));
        }
        // The row identities must be non-NULL and present in both schemas.
        for (side, source) in [("left", &view.left), ("right", &view.right)] {
            for key in &source.primary_keys {
                let field = source.schema.field_with_name(key).map_err(|_| {
                    report!(
                        "join view {}: {side} key {key} is not in the source",
                        view.view_id
                    )
                })?;
                if field.is_nullable() {
                    return Err(report!(
                        "join view {}: {side} key {key} must be non-nullable",
                        view.view_id
                    ));
                }
            }
        }
        let expected = if view.output_columns.is_empty() {
            keyed_join_view_schema_with_keys(
                &view.left.schema,
                &view.right.schema,
                &view.left.primary_keys,
                &view.right.primary_keys,
                &view.join_keys,
                &view.key_exprs,
                &view.left_value,
                &view.right_value,
            )?
        } else {
            wide_keyed_join_view_schema_with_keys(
                &view.left.schema,
                &view.right.schema,
                &view.left.primary_keys,
                &view.right.primary_keys,
                &view.join_keys,
                &view.key_exprs,
                &view.output_columns,
            )?
        };
        for field in expected.fields() {
            let actual =
                view.output
                    .schema
                    .field_with_name(field.name())
                    .map_err(|_| {
                        report!(
                            "join view {}: output table {} is missing column {}",
                            view.view_id,
                            view.output.table_name,
                            field.name()
                        )
                    })?;
            if actual.data_type() != field.data_type() {
                return Err(report!(
                    "join view {}: output column {} has type {} instead of {}",
                    view.view_id,
                    field.name(),
                    actual.data_type(),
                    field.data_type()
                ));
            }
        }
        let expected_keys = keyed_join_output_primary_keys(
            &view.left.primary_keys,
            &view.right.primary_keys,
        );
        if view.output.primary_keys != expected_keys {
            return Err(report!(
                "join view {}: output primary keys must be [{}]",
                view.view_id,
                expected_keys.join(", ")
            ));
        }
    } else if !view.output.primary_keys.is_empty() {
        return Err(report!(
            "join view {}: an append-only join output must not have primary keys",
            view.view_id
        ));
    }
    if let Some(filter) = &view.pair_filter {
        if view.output_columns.is_empty() {
            validate_pair_filter(
                &view.left,
                &view.left_value,
                &view.right,
                &view.right_value,
                filter,
            )?;
        } else {
            validate_wide_pair_filter(
                &view.left,
                &view.right,
                &view.join_keys,
                right_keys,
                &view.key_exprs,
                &view.output_columns,
                filter,
            )?;
        }
    }
    Ok(())
}

/// The join key columns of one side: a plain column (`name`, or the aligned
/// `right_keys` entry) or the rendered key expression, aliased so the pair
/// join can use it (`__right_<key>` on the right side).
pub(crate) fn join_side_key_columns(
    context: &SessionContext,
    schema: &DFSchema,
    join_keys: &[String],
    exprs: &[String],
    right_keys: &[String],
    side: JoinSide,
) -> Result<Vec<Expr>> {
    let mut columns = Vec::with_capacity(join_keys.len());
    for (index, key) in join_keys.iter().enumerate() {
        let computed = exprs.get(index).filter(|expr| !expr.is_empty());
        let column = match computed {
            Some(expr) => context
                .state()
                .create_logical_expr(expr, schema)
                .map_err(|error| report!("invalid join key {expr:?}: {error}"))?,
            None => {
                let name = match side {
                    JoinSide::Left => key.clone(),
                    JoinSide::Right => right_keys
                        .get(index)
                        .cloned()
                        .unwrap_or_else(|| key.clone()),
                };
                col(name.as_str())
            }
        };
        columns.push(match side {
            JoinSide::Left => column.alias(key.as_str()),
            JoinSide::Right => column.alias(format!("__right_{key}")),
        });
    }
    Ok(columns)
}

/// Materialize one side's computed key expressions on a frame, under `names`
/// (a plain key is already a column of the frame).  The affected detection of
/// the outer joins probes by key name, so a computed key has to exist as a
/// column first.
/// The plain join keys that are also range partition columns of a side state.
///
/// A computed key may render to a value unrelated to the source partition
/// column it is named after, so only plain keys are safe for pruning.
fn plain_join_partition_columns(
    view: &JoinView,
    side: JoinSide,
    state: &IvmTable,
) -> Vec<String> {
    if state.range_partition_columns.is_empty() {
        return Vec::new();
    }
    let right_keys: &[String] = if view.right_keys.is_empty() {
        &view.join_keys
    } else {
        &view.right_keys
    };
    let (keys, exprs): (&[String], &[String]) = match side {
        JoinSide::Left => (&view.join_keys, &view.key_exprs.left),
        JoinSide::Right => (right_keys, &view.key_exprs.right),
    };
    keys.iter()
        .enumerate()
        .filter(|(index, _)| exprs.get(*index).is_none_or(|expr| expr.is_empty()))
        .map(|(_, key)| key.clone())
        .filter(|key| state.range_partition_columns.contains(key))
        .collect()
}

/// The source columns a join side state must keep for one view: the primary
/// keys, the join keys (or the columns their expressions read), the side's
/// payload or wide output columns, and the side filter's columns.  The state
/// source helper adds the partition, bucket and CDC bookkeeping columns.
fn join_side_state_columns(
    source: &IvmTable,
    join_keys: &[String],
    key_exprs: &[String],
    value: &str,
    output_columns: &[JoinOutputColumn],
    side: JoinSide,
    filter: Option<&str>,
) -> Result<Vec<String>> {
    let context = refresh_session_local();
    let mut columns = source.primary_keys.clone();
    for (index, key) in join_keys.iter().enumerate() {
        if let Some(expression) = key_exprs.get(index).filter(|expr| !expr.is_empty()) {
            for column in filter_columns(&context, &source.schema, expression)? {
                if !columns.contains(&column) {
                    columns.push(column);
                }
            }
        } else if !columns.contains(key) {
            columns.push(key.clone());
        }
    }
    if output_columns.is_empty() {
        if !columns.iter().any(|column| column == value) {
            columns.push(value.to_string());
        }
    } else {
        for column in output_columns.iter().filter(|column| column.side == side) {
            if !columns.contains(&column.column) {
                columns.push(column.column.clone());
            }
        }
    }
    if let Some(filter) = filter {
        for column in filter_columns(&context, &source.schema, filter)? {
            if !columns.contains(&column) {
                columns.push(column);
            }
        }
    }
    Ok(columns)
}

/// The payload columns of a join side state, or the full source schema when
/// no side state exists.
fn state_payload_columns(state: Option<&IvmTable>, source: &IvmTable) -> Vec<String> {
    match state {
        Some(state) => state
            .schema
            .fields()
            .iter()
            .filter(|field| field.name() != super::join_state::IVM_JOIN_KEY_COLUMN)
            .map(|field| field.name().clone())
            .collect(),
        None => source
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect(),
    }
}

pub(crate) fn with_computed_keys(
    context: &SessionContext,
    frame: DataFrame,
    exprs: &[String],
    names: &[String],
) -> Result<DataFrame> {
    let mut frame = frame;
    for (index, name) in names.iter().enumerate() {
        let computed = exprs.get(index).filter(|expr| !expr.is_empty());
        if let Some(rendered) = computed {
            let expr = context
                .state()
                .create_logical_expr(rendered, frame.schema())?;
            frame = frame.with_column(name, expr)?;
        }
    }
    Ok(frame)
}

/// Project one side's key columns under its own key names: a computed key is
/// selected as its expression, a plain key as its column.
fn key_columns(
    context: &SessionContext,
    schema: &DFSchema,
    exprs: &[String],
    keys: &[String],
) -> Result<Vec<Expr>> {
    keys.iter()
        .enumerate()
        .map(
            |(index, key)| match exprs.get(index).filter(|expr| !expr.is_empty()) {
                Some(rendered) => Ok(context
                    .state()
                    .create_logical_expr(rendered, schema)?
                    .alias(key.as_str())),
                None => Ok(col(key.as_str())),
            },
        )
        .collect()
}

/// Project an inner equi-join onto `(join keys, left value, right value)`.
///
/// The right side's key columns are aliased before the join because DataFusion
/// rejects duplicate qualified fields for the same name.
/// The right source's join key columns of a pair join (the left names when
/// the keys share them).
fn effective_right_keys<'a>(parts: &'a PairJoin<'_>) -> &'a [String] {
    if parts.right_keys.is_empty() {
        parts.join_keys
    } else {
        parts.right_keys
    }
}

/// The intermediate column name of a wide join output on one side.
pub(crate) fn join_side_alias(side: JoinSide, name: &str) -> String {
    match side {
        JoinSide::Left => format!("__left_{name}"),
        JoinSide::Right => format!("__right_{name}"),
    }
}

/// The intermediate name of a wide output column in a pair filter.
pub(crate) fn wide_pair_alias(column: &JoinOutputColumn) -> String {
    quote_ident(&join_side_alias(column.side, &column.name))
}

/// Apply a pair filter (over `left_value` / `right_value`) to the joined
/// pairs before the output projection.
pub(super) fn apply_pair_filter(
    joined: DataFrame,
    filter: Option<&str>,
) -> Result<DataFrame> {
    match filter {
        Some(filter) => {
            let context = refresh_session_local();
            let expression = context
                .state()
                .create_logical_expr(filter, joined.schema())
                .map_err(|error| report!("invalid pair filter {filter:?}: {error}"))?;
            Ok(joined.filter(expression)?)
        }
        None => Ok(joined),
    }
}

fn join_projection(
    context: &SessionContext,
    left: DataFrame,
    right: DataFrame,
    view: &JoinView,
) -> Result<DataFrame> {
    let wide = !view.output_columns.is_empty();
    let right_keys = if view.right_keys.is_empty() {
        view.join_keys.clone()
    } else {
        view.right_keys.clone()
    };
    let mut left_columns = join_side_key_columns(
        context,
        left.schema(),
        &view.join_keys,
        &view.key_exprs.left,
        &[],
        JoinSide::Left,
    )?;
    if wide {
        for column in view
            .output_columns
            .iter()
            .filter(|column| column.side == JoinSide::Left)
        {
            left_columns.push(
                col(column.column.as_str())
                    .alias(join_side_alias(JoinSide::Left, &column.name)),
            );
        }
    } else {
        left_columns.push(col(view.left_value.as_str()).alias("left_value"));
    }
    let left = left.select(left_columns)?;
    let mut right_columns = join_side_key_columns(
        context,
        right.schema(),
        &view.join_keys,
        &view.key_exprs.right,
        &right_keys,
        JoinSide::Right,
    )?;
    if wide {
        for column in view
            .output_columns
            .iter()
            .filter(|column| column.side == JoinSide::Right)
        {
            right_columns.push(
                col(column.column.as_str())
                    .alias(join_side_alias(JoinSide::Right, &column.name)),
            );
        }
    } else {
        right_columns.push(col(view.right_value.as_str()).alias("right_value"));
    }
    let right = right.select(right_columns)?;

    let key_names = view
        .join_keys
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let right_key_names = view
        .join_keys
        .iter()
        .map(|key| format!("__right_{key}"))
        .collect::<Vec<_>>();
    let right_key_refs = right_key_names
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let joined = if view.null_safe {
        // A NULL join key matches another NULL join key.
        let plan = LogicalPlanBuilder::new(left.logical_plan().clone())
            .join_detailed(
                right.logical_plan().clone(),
                JoinType::Inner,
                (key_names.clone(), right_key_names.clone()),
                None,
                NullEquality::NullEqualsNull,
            )?
            .build()?;
        DataFrame::new(context.state(), plan)
    } else {
        left.join(right, JoinType::Inner, &key_names, &right_key_refs, None)?
    };
    let joined = apply_pair_filter(joined, view.pair_filter.as_deref())?;

    let mut output = view
        .join_keys
        .iter()
        .map(|key| col(key.as_str()))
        .collect::<Vec<_>>();
    if wide {
        for column in &view.output_columns {
            output.push(
                col(join_side_alias(column.side, &column.name).as_str())
                    .alias(column.name.as_str()),
            );
        }
    } else {
        output.push(col("left_value"));
        output.push(col("right_value"));
    }
    Ok(joined.select(output)?)
}

/// A semi join on equality keys, matching NULL keys with NULL keys when the
/// view is null-safe.  The key columns of the two sides may be named
/// differently.
fn keyed_semi_join(
    context: &SessionContext,
    left: DataFrame,
    right: DataFrame,
    left_keys: &[&str],
    right_keys: &[&str],
    null_safe: bool,
) -> Result<DataFrame> {
    if !null_safe {
        return Ok(left.join(right, JoinType::LeftSemi, left_keys, right_keys, None)?);
    }
    let plan = LogicalPlanBuilder::new(left.logical_plan().clone())
        .join_detailed(
            right.logical_plan().clone(),
            JoinType::LeftSemi,
            (
                left_keys
                    .iter()
                    .map(|key| key.to_string())
                    .collect::<Vec<_>>(),
                right_keys
                    .iter()
                    .map(|key| key.to_string())
                    .collect::<Vec<_>>(),
            ),
            None,
            NullEquality::NullEqualsNull,
        )?
        .build()?;
    Ok(DataFrame::new(context.state(), plan))
}

/// A semi/anti join between two frames on the same row-identity columns.
///
/// A row identity of an internal view may contain NULL (a NULL group key), so
/// a plain equality join would keep the stale side-state row alongside its
/// new version.  Identity comparison is null-safe by definition.
pub(crate) fn null_safe_identity_join(
    context: &SessionContext,
    left: DataFrame,
    right: DataFrame,
    keys: &[String],
    join_type: JoinType,
) -> Result<DataFrame> {
    debug_assert!(matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti));
    let plan = LogicalPlanBuilder::new(left.logical_plan().clone())
        .join_detailed(
            right.logical_plan().clone(),
            join_type,
            (keys.to_vec(), keys.to_vec()),
            None,
            NullEquality::NullEqualsNull,
        )?
        .build()?;
    Ok(DataFrame::new(context.state(), plan))
}

/// Project an inner equi-join of two keyed sources onto
/// `(join keys, left value, right value, left pk*, right pk*)`.
fn keyed_join_projection(
    context: &SessionContext,
    left: DataFrame,
    right: DataFrame,
    parts: &PairJoin<'_>,
    join_type: JoinType,
) -> Result<DataFrame> {
    let wide = !parts.output_columns.is_empty();
    let mut left_columns = join_side_key_columns(
        context,
        left.schema(),
        parts.join_keys,
        &parts.key_exprs.left,
        &[],
        JoinSide::Left,
    )?;
    if wide {
        for column in parts
            .output_columns
            .iter()
            .filter(|column| column.side == JoinSide::Left)
        {
            left_columns.push(
                col(column.column.as_str())
                    .alias(join_side_alias(JoinSide::Left, &column.name)),
            );
        }
    } else {
        left_columns.push(col(parts.left_value).alias("left_value"));
    }
    for key in parts.left_primary_keys {
        left_columns.push(col(key.as_str()).alias(left_pk_alias(key)));
    }
    if parts.identity_column {
        left_columns.push(
            identity_side_expr(&parts.left_table.primary_keys, &parts.left_table.schema)?
                .alias(LEFT_IDENTITY_COLUMN),
        );
    }
    let left = left.select(left_columns)?;

    let mut right_columns = join_side_key_columns(
        context,
        right.schema(),
        parts.join_keys,
        &parts.key_exprs.right,
        effective_right_keys(parts),
        JoinSide::Right,
    )?;
    if wide {
        for column in parts
            .output_columns
            .iter()
            .filter(|column| column.side == JoinSide::Right)
        {
            right_columns.push(
                col(column.column.as_str())
                    .alias(join_side_alias(JoinSide::Right, &column.name)),
            );
        }
    } else {
        right_columns.push(col(parts.right_value).alias("right_value"));
    }
    for key in parts.right_primary_keys {
        right_columns.push(col(key.as_str()).alias(right_pk_alias(key)));
    }
    if parts.identity_column {
        right_columns.push(
            identity_side_expr(
                &parts.right_table.primary_keys,
                &parts.right_table.schema,
            )?
            .alias(RIGHT_IDENTITY_COLUMN),
        );
    }
    let right = right.select(right_columns)?;

    let key_names = parts
        .join_keys
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let right_key_names = parts
        .join_keys
        .iter()
        .map(|key| format!("__right_{key}"))
        .collect::<Vec<_>>();
    let right_key_refs = right_key_names
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let joined = if key_names.is_empty() {
        // A cross join has no equality keys.
        let plan = datafusion::logical_expr::LogicalPlanBuilder::new(
            left.logical_plan().clone(),
        )
        .cross_join(right.logical_plan().clone())?
        .build()?;
        DataFrame::new(context.state(), plan)
    } else if parts.null_safe {
        // A NULL join key matches another NULL join key.
        let plan = LogicalPlanBuilder::new(left.logical_plan().clone())
            .join_detailed(
                right.logical_plan().clone(),
                join_type,
                (key_names.clone(), right_key_names.clone()),
                None,
                NullEquality::NullEqualsNull,
            )?
            .build()?;
        DataFrame::new(context.state(), plan)
    } else {
        left.join(right, join_type, &key_names, &right_key_refs, None)?
    };
    let joined = apply_pair_filter(joined, parts.pair_filter)?;

    // The common key column always carries the left input's key; a padded
    // left side (a right-only FULL JOIN row) leaves it NULL.
    let mut output = parts
        .join_keys
        .iter()
        .map(|key| col(key.as_str()))
        .collect::<Vec<_>>();
    if wide {
        for column in parts.output_columns {
            output.push(
                col(join_side_alias(column.side, &column.name).as_str())
                    .alias(column.name.as_str()),
            );
        }
    } else {
        output.push(col("left_value"));
        output.push(col("right_value"));
    }
    for key in parts.left_primary_keys {
        output.push(col(left_pk_alias(key)));
    }
    for key in parts.right_primary_keys {
        output.push(col(right_pk_alias(key)));
    }
    if parts.identity_column {
        output.push(col(LEFT_IDENTITY_COLUMN));
        output.push(col(RIGHT_IDENTITY_COLUMN));
    }
    Ok(joined.select(output)?)
}

/// Where the pair identity of [`keyed_join_output_columns`] comes from.
#[derive(Clone, Copy)]
enum IdentitySource {
    /// The frame already stores the column (a materialized view row).
    Stored,
    /// Compose it from the per-side encodings the pair projection carries.
    EncodedSides,
}

/// The output columns of a keyed join in schema order.
fn keyed_join_output_columns(
    parts: &PairJoin<'_>,
    identity: IdentitySource,
) -> Result<Vec<datafusion::logical_expr::Expr>> {
    let mut output = parts
        .join_keys
        .iter()
        .map(|key| col(key.as_str()))
        .collect::<Vec<_>>();
    if parts.output_columns.is_empty() {
        output.push(col("left_value"));
        output.push(col("right_value"));
    } else {
        for column in parts.output_columns {
            output.push(col(column.name.as_str()));
        }
    }
    for key in parts.left_primary_keys {
        output.push(col(left_pk_alias(key).as_str()));
    }
    for key in parts.right_primary_keys {
        output.push(col(right_pk_alias(key).as_str()));
    }
    if parts.identity_column {
        output.push(match identity {
            IdentitySource::Stored => col(IVM_PAIR_IDENTITY_COLUMN),
            IdentitySource::EncodedSides => pair_identity_from_sides()?,
        });
    }
    Ok(output)
}

/// Encode one side's primary keys into a single text column, evaluated on
/// that side's own frame (below the join), so no struct field access ever
/// flows into the join.
fn identity_side_expr(primary_keys: &[String], schema: &Schema) -> Result<Expr> {
    let mut parts = Vec::new();
    for key in primary_keys {
        parts.push(encoded_identity_part(
            col(key.as_str()),
            &field_type(schema, key)?,
        )?);
    }
    Ok(concat(parts))
}

/// The non-null row identity of a derived outer-join step: both sides'
/// primary keys, length prefixed (`v<octets>:<text>`) so concatenating them
/// cannot collide; an unmatched row (a NULL-padded side) encodes as `n`.
///
/// The per-side texts are computed by the pair projection below the join
/// (see [`keyed_join_projection`], [`LEFT_IDENTITY_COLUMN`]); composing them
/// here keeps one collision-free identity for every outer join.
fn pair_identity_from_sides() -> Result<Expr> {
    let mut parts = Vec::new();
    for name in [LEFT_IDENTITY_COLUMN, RIGHT_IDENTITY_COLUMN] {
        let value = col(name);
        parts.push(
            when(value.clone().is_null(), lit("n"))
                .otherwise(value)
                .map_err(|error| report!("the row identity: {error}"))?,
        );
    }
    Ok(concat(parts).alias(IVM_PAIR_IDENTITY_COLUMN))
}

/// One length-prefixed component of a pair identity; NULL encodes as `n`.
///
/// A struct key recurses field by field: every part carries its own length or
/// null marker, so the concatenation stays collision free even when the text
/// forms could otherwise run together.
fn encoded_identity_part(value: Expr, data_type: &DataType) -> Result<Expr> {
    let encoded = match data_type {
        DataType::Struct(fields) => {
            let mut parts = vec![lit("s")];
            for field in fields {
                let field_value = get_field(value.clone(), field.name().as_str());
                parts.push(encoded_identity_part(field_value, field.data_type())?);
            }
            concat(parts)
        }
        _ => {
            let text = Expr::Cast(Cast::new(Box::new(value.clone()), DataType::Utf8));
            let length = Expr::Cast(Cast::new(
                Box::new(octet_length(text.clone())),
                DataType::Utf8,
            ));
            concat(vec![lit("v"), length, lit(":"), text])
        }
    };
    when(value.is_null(), lit("n"))
        .otherwise(encoded)
        .map_err(|error| report!("the row identity for a {data_type} key: {error}"))
}

/// Whether a key type can be encoded into a row identity: a struct recurses
/// through its fields, a list or map primary key cannot.
fn identity_type_supported(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(fields) => fields
            .iter()
            .all(|field| identity_type_supported(field.data_type())),
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Map(_, _)
        | DataType::Dictionary(_, _)
        | DataType::Union(_, _)
        | DataType::Null => false,
        _ => true,
    }
}

/// The identity keys of an outer-join spec hold only encodable types.
pub(crate) fn validate_identity_keys(left: &IvmTable, right: &IvmTable) -> Result<()> {
    for (table, side) in [(left, "left"), (right, "right")] {
        for key in &table.primary_keys {
            let data_type = field_type(&table.schema, key)?;
            if !identity_type_supported(&data_type) {
                return Err(report!(
                    "the row identity of a derived outer join cannot encode \
                     the {side} {data_type} primary key {key}"
                )
                .attach(crate::sql::UnsupportedShape));
            }
        }
    }
    Ok(())
}

/// The shape of a pair-keyed join used by the projection helpers.
struct PairJoin<'a> {
    join_keys: &'a [String],
    /// The right source's key columns when they differ from `join_keys`.
    right_keys: &'a [String],
    /// The rendered key expressions aligned with `join_keys`.
    key_exprs: &'a JoinKeyExprs,
    left_value: &'a str,
    right_value: &'a str,
    /// The wide output columns; empty means the compact payload shape.
    output_columns: &'a [JoinOutputColumn],
    left_primary_keys: &'a [String],
    right_primary_keys: &'a [String],
    /// The two sources, for the row identity's key types.
    left_table: &'a IvmTable,
    right_table: &'a IvmTable,
    /// An optional filter over `left_value` / `right_value` the joined pair
    /// must satisfy (a non-equality join condition).
    pair_filter: Option<&'a str>,
    /// Whether the MV materializes the non-null row identity column.
    identity_column: bool,
    /// Whether a NULL join key matches another NULL join key.
    null_safe: bool,
}

impl JoinView {
    fn parts(&self) -> PairJoin<'_> {
        PairJoin {
            join_keys: &self.join_keys,
            right_keys: &self.right_keys,
            key_exprs: &self.key_exprs,
            left_value: &self.left_value,
            right_value: &self.right_value,
            output_columns: &self.output_columns,
            left_primary_keys: &self.left.primary_keys,
            right_primary_keys: &self.right.primary_keys,
            left_table: &self.left,
            right_table: &self.right,
            pair_filter: self.pair_filter.as_deref(),
            identity_column: false,
            null_safe: self.null_safe,
        }
    }
}

impl LeftJoinView {
    fn parts(&self) -> PairJoin<'_> {
        PairJoin {
            join_keys: &self.join_keys,
            right_keys: &self.right_keys,
            key_exprs: &self.key_exprs,
            left_value: &self.left_value,
            right_value: &self.right_value,
            output_columns: &self.output_columns,
            left_primary_keys: &self.left.primary_keys,
            right_primary_keys: &self.right.primary_keys,
            left_table: &self.left,
            right_table: &self.right,
            pair_filter: None,
            identity_column: self.identity_column,
            null_safe: self.null_safe,
        }
    }
}

/// Whether a join view takes the keyed (upsert) path.
fn join_is_keyed(view: &JoinView) -> bool {
    !view.left.primary_keys.is_empty() || !view.right.primary_keys.is_empty()
}

/// Add the encoded join-key column to a contribution frame without collecting
/// the delta key batches in the driver.
pub(crate) fn encode_join_key_frame(
    context: &SessionContext,
    frame: DataFrame,
    _source: &IvmTable,
    join_keys: &[String],
) -> Result<DataFrame> {
    let schema = frame.schema().as_arrow();
    // Validate the key columns before planning; the UDF itself rebuilds its
    // encoder from the argument types so a worker can resolve it by name.
    for key in join_keys {
        schema.field_with_name(key)?;
    }
    let udf = super::worker_join_key_udf();
    let key = udf.call(
        join_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>(),
    );
    context.register_udf((*udf).clone());
    Ok(frame.with_column(super::join_state::IVM_JOIN_KEY_COLUMN, key)?)
}

impl IvmRuntime {
    /// Symmetric lookup of the left rows whose join keys occur in the right
    /// delta.  Used by a right-only keyed join window so the left state does
    /// not have to be scanned in full.
    async fn lookup_join_left_state(
        &self,
        context: &SessionContext,
        view: &JoinView,
        left_state: Option<&IvmTable>,
        delta_right: &DataFrame,
    ) -> Result<Option<DataFrame>> {
        use super::keyed_plan::{
            IVM_STATE_COLUMN_PREFIX, IvmLookupTable, groups_by_bucket,
        };
        let right_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        let contribution = if view.key_exprs.right.iter().any(|expr| !expr.is_empty()) {
            super::join_state::materialize_join_keys(
                context,
                delta_right.clone(),
                &view.key_exprs.right,
                &view.join_keys,
            )?
            .select(
                view.join_keys
                    .iter()
                    .map(|key| col(key.as_str()))
                    .collect::<Vec<_>>(),
            )?
        } else {
            delta_right.clone().select(
                view.join_keys
                    .iter()
                    .enumerate()
                    .map(|(index, key)| {
                        col(right_keys[index].as_str()).alias(key.as_str())
                    })
                    .collect::<Vec<_>>(),
            )?
        }
        .distinct()?;
        if let Some(left_state) = left_state {
            let natural = left_state
                .schema
                .field_with_name(super::join_state::IVM_JOIN_KEY_COLUMN)
                .is_err();
            let contribution = if natural {
                contribution
            } else {
                encode_join_key_frame(context, contribution, &view.left, &view.join_keys)?
            };
            let bucket_count = if natural {
                if left_state.bucket_columns == view.join_keys {
                    left_state
                        .hash_bucket_num
                        .parse::<usize>()
                        .ok()
                        .filter(|count| *count > 1)
                        .unwrap_or(1)
                } else {
                    1
                }
            } else if left_state.bucket_columns.len() == 1
                && left_state.bucket_columns[0] == super::join_state::IVM_JOIN_KEY_COLUMN
            {
                left_state
                    .hash_bucket_num
                    .parse::<usize>()
                    .ok()
                    .filter(|count| *count > 1)
                    .unwrap_or(1)
            } else {
                1
            };
            let partition_columns = if natural {
                left_state.range_partition_columns.clone()
            } else {
                plain_join_partition_columns(view, JoinSide::Left, left_state)
            };
            let key = if natural {
                super::keyed_plan::PkLookupKey::Columns {
                    input_columns: view.join_keys.clone(),
                    table_columns: view.join_keys.clone(),
                    null_safe: view.null_safe,
                }
            } else {
                super::keyed_plan::PkLookupKey::BinaryRow {
                    column: super::join_state::IVM_JOIN_KEY_COLUMN.to_string(),
                }
            };
            let (contribution, inferred, materialized) = self
                .materialize_for_partitions(
                    context,
                    contribution,
                    &key,
                    &partition_columns,
                )
                .await?;
            let groups = match &inferred {
                Some(restriction) => {
                    left_state
                        .current_groups_for_partitions(&self.client, restriction)
                        .await?
                }
                None => left_state.current_groups(&self.client).await?,
            };
            let groups = groups_by_bucket(groups, bucket_count);
            let provider = if natural {
                IvmLookupTable::columns(
                    contribution,
                    left_state.clone(),
                    groups,
                    view.join_keys.clone(),
                    view.join_keys.clone(),
                    bucket_count,
                    (bucket_count > 1).then(|| view.join_keys.clone()),
                    true,
                )
                .with_null_safe(view.null_safe)
            } else {
                IvmLookupTable::binary(
                    contribution,
                    left_state.clone(),
                    groups,
                    super::join_state::IVM_JOIN_KEY_COLUMN.to_string(),
                    bucket_count,
                    true,
                    partition_columns,
                )
            };
            let provider = if materialized {
                provider.with_prepruned_groups()
            } else {
                provider
            };
            let frame = provider.into_dataframe(context).await?;
            let projections = left_state
                .schema
                .fields()
                .iter()
                .filter(|field| {
                    natural || field.name() != super::join_state::IVM_JOIN_KEY_COLUMN
                })
                .map(|field| {
                    column_expr(&format!("{IVM_STATE_COLUMN_PREFIX}{}", field.name()))
                        .alias(field.name())
                })
                .collect::<Vec<_>>();
            let frame = frame.select(projections)?;
            return Ok(Some(filter_deletes(frame, change_column(&view.left))?));
        }
        if view.left.primary_keys.is_empty() {
            return Ok(None);
        }
        let key_exprs_empty = view
            .key_exprs
            .left
            .iter()
            .chain(&view.key_exprs.right)
            .all(|expr| expr.is_empty());
        let access = super::join_state::join_side_access(
            &view.left,
            &view.join_keys,
            key_exprs_empty,
            view.null_safe,
        );
        if access.needs_state() {
            return Ok(None);
        }
        self.lookup_source_by_join_keys(
            context,
            &view.left,
            contribution,
            &view.join_keys,
            &view.join_keys,
            true,
        )
        .await
        .map(Some)
    }
}

impl IvmRuntime {
    /// Read all right rows matching the left delta's join keys.  Side state is
    /// used when present; otherwise the right source is the keyed state.
    pub(crate) async fn lookup_right_rows_for_left_keys(
        &self,
        context: &SessionContext,
        view: &JoinView,
        right_state: Option<&IvmTable>,
        right_join_keys: &[String],
        delta_left: &DataFrame,
    ) -> Result<DataFrame> {
        if let Some(right_state) = right_state
            && let Some(frame) = self
                .lookup_join_right_state(context, view, right_state, delta_left)
                .await?
        {
            return Ok(frame);
        }
        let key_exprs_empty = view
            .key_exprs
            .left
            .iter()
            .chain(&view.key_exprs.right)
            .all(|expr| expr.is_empty());
        let access = super::join_state::join_side_access(
            &view.right,
            right_join_keys,
            key_exprs_empty,
            view.null_safe,
        );
        if view.right.primary_keys.is_empty() || !access.needs_state() {
            let keys = view
                .join_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();
            let contribution = delta_left.clone().select(keys)?.distinct()?;
            return self
                .lookup_source_by_positional_join_keys(
                    context,
                    &view.right,
                    contribution,
                    &view.join_keys,
                    right_join_keys,
                    true,
                    view.null_safe,
                )
                .await;
        }
        Err(report!("right join state lookup is unavailable"))
    }

    /// Read left side-state rows for an already-projected join-key
    /// contribution.  Returns `None` when no side state exists (the source is
    /// then the keyed table).
    async fn lookup_join_left_state_by_keys(
        &self,
        context: &SessionContext,
        view: &JoinView,
        left_state: Option<&IvmTable>,
        contribution: DataFrame,
        _allow_hash_join: bool,
    ) -> Result<Option<DataFrame>> {
        use super::keyed_plan::{
            IVM_STATE_COLUMN_PREFIX, IvmLookupTable, groups_by_bucket,
        };
        let Some(left_state) = left_state else {
            return Ok(None);
        };
        let natural = left_state
            .schema
            .field_with_name(super::join_state::IVM_JOIN_KEY_COLUMN)
            .is_err();
        let contribution = if natural {
            contribution
        } else {
            encode_join_key_frame(context, contribution, &view.left, &view.join_keys)?
        };
        let bucket_count = if natural {
            if left_state.bucket_columns == view.join_keys {
                left_state
                    .hash_bucket_num
                    .parse::<usize>()
                    .ok()
                    .filter(|count| *count > 1)
                    .unwrap_or(1)
            } else {
                1
            }
        } else if left_state.bucket_columns.len() == 1
            && left_state.bucket_columns[0] == super::join_state::IVM_JOIN_KEY_COLUMN
        {
            left_state
                .hash_bucket_num
                .parse::<usize>()
                .ok()
                .filter(|count| *count > 1)
                .unwrap_or(1)
        } else {
            1
        };
        let partition_columns = if natural {
            left_state.range_partition_columns.clone()
        } else {
            plain_join_partition_columns(view, JoinSide::Left, left_state)
        };
        let key = if natural {
            super::keyed_plan::PkLookupKey::Columns {
                input_columns: view.join_keys.clone(),
                table_columns: view.join_keys.clone(),
                null_safe: view.null_safe,
            }
        } else {
            super::keyed_plan::PkLookupKey::BinaryRow {
                column: super::join_state::IVM_JOIN_KEY_COLUMN.to_string(),
            }
        };
        let (contribution, inferred, materialized) = self
            .materialize_for_partitions(context, contribution, &key, &partition_columns)
            .await?;
        let groups = match &inferred {
            Some(restriction) => {
                left_state
                    .current_groups_for_partitions(&self.client, restriction)
                    .await?
            }
            None => left_state.current_groups(&self.client).await?,
        };
        let groups = groups_by_bucket(groups, bucket_count);
        let provider = if natural {
            IvmLookupTable::columns(
                contribution,
                left_state.clone(),
                groups,
                view.join_keys.clone(),
                view.join_keys.clone(),
                bucket_count,
                (bucket_count > 1).then(|| view.join_keys.clone()),
                true,
            )
            .with_null_safe(view.null_safe)
        } else {
            IvmLookupTable::binary(
                contribution,
                left_state.clone(),
                groups,
                super::join_state::IVM_JOIN_KEY_COLUMN.to_string(),
                bucket_count,
                true,
                partition_columns,
            )
        };
        let provider = if materialized {
            provider.with_prepruned_groups()
        } else {
            provider
        };
        let frame = provider.into_dataframe(context).await?;
        let projections = left_state
            .schema
            .fields()
            .iter()
            .filter(|field| {
                natural || field.name() != super::join_state::IVM_JOIN_KEY_COLUMN
            })
            .map(|field| {
                column_expr(&format!("{IVM_STATE_COLUMN_PREFIX}{}", field.name()))
                    .alias(field.name())
            })
            .collect::<Vec<_>>();
        Ok(Some(filter_deletes(
            frame.select(projections)?,
            change_column(&view.left),
        )?))
    }

    /// Read all current left rows for a join-key contribution, using the side
    /// state when present and the source as the keyed table otherwise.
    pub(crate) async fn lookup_left_rows_for_keys(
        &self,
        context: &SessionContext,
        view: &JoinView,
        left_state: Option<&IvmTable>,
        contribution: DataFrame,
        _allow_hash_join: bool,
    ) -> Result<DataFrame> {
        if let Some(frame) = self
            .lookup_join_left_state_by_keys(
                context,
                view,
                left_state,
                contribution.clone(),
                _allow_hash_join,
            )
            .await?
        {
            return Ok(frame);
        }
        if view.left.primary_keys.is_empty() {
            return Err(report!("left join state lookup is unavailable"));
        }
        // A plain PK-prefix join key needs no side state: probe the source's
        // own locator by the prefix columns.  Otherwise the source can only
        // serve the lookup when its primary key equals the join key set.
        let key_exprs_empty = view
            .key_exprs
            .left
            .iter()
            .chain(&view.key_exprs.right)
            .all(|expr| expr.is_empty());
        let access = super::join_state::join_side_access(
            &view.left,
            &view.join_keys,
            key_exprs_empty,
            view.null_safe,
        );
        if access.needs_state() {
            return Err(report!("left join state lookup is unavailable"));
        }
        let table_columns = view.join_keys.clone();
        if view.null_safe {
            self.lookup_source_by_join_keys_null_safe(
                context,
                &view.left,
                contribution,
                &view.join_keys,
                &table_columns,
                true,
            )
            .await
        } else {
            self.lookup_source_by_join_keys(
                context,
                &view.left,
                contribution,
                &view.join_keys,
                &table_columns,
                true,
            )
            .await
        }
    }
}

impl IvmRuntime {
    /// Read all left rows matching the right delta's join keys.
    async fn lookup_left_rows_for_right_keys(
        &self,
        context: &SessionContext,
        view: &JoinView,
        left_state: Option<&IvmTable>,
        delta_right: &DataFrame,
    ) -> Result<DataFrame> {
        if let Some(frame) = self
            .lookup_join_left_state(context, view, left_state, delta_right)
            .await?
        {
            return Ok(frame);
        }
        if view.left.primary_keys.is_empty() {
            return Err(report!("left join state lookup is unavailable"));
        }
        let right_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        let exprs = view
            .join_keys
            .iter()
            .enumerate()
            .map(|(index, key)| col(right_keys[index].as_str()).alias(key.as_str()))
            .collect::<Vec<_>>();
        let contribution = delta_right.clone().select(exprs)?.distinct()?;
        let key_exprs_empty = view
            .key_exprs
            .left
            .iter()
            .chain(&view.key_exprs.right)
            .all(|expr| expr.is_empty());
        let access = super::join_state::join_side_access(
            &view.left,
            &view.join_keys,
            key_exprs_empty,
            view.null_safe,
        );
        if access.needs_state() {
            return Err(report!("left join state lookup is unavailable"));
        }
        if view.null_safe {
            self.lookup_source_by_join_keys_null_safe(
                context,
                &view.left,
                contribution,
                &view.join_keys,
                &view.join_keys,
                true,
            )
            .await
        } else {
            self.lookup_source_by_join_keys(
                context,
                &view.left,
                contribution,
                &view.join_keys,
                &view.join_keys,
                true,
            )
            .await
        }
    }

    /// Read the current rows of both sides for a one-sided join window.
    ///
    /// The changed side is the delta; the unchanged side is read by the
    /// delta's join keys through the source or its side state.  The caller
    /// falls back to the full source scan when a side has no usable keyed
    /// lookup.  Both-sided windows keep the existing full inclusion-exclusion
    /// path because they need the two before/after combinations.
    pub(crate) async fn keyed_one_sided_join_sides(
        &self,
        context: &SessionContext,
        view: &JoinView,
        left_state: Option<&IvmTable>,
        right_state: Option<&IvmTable>,
        delta_left: Option<&DataFrame>,
        delta_right: Option<&DataFrame>,
        right_window: Option<&SourceWindow>,
    ) -> Result<Option<(DataFrame, DataFrame)>> {
        let left_changed = delta_left.is_some();
        let right_changed = delta_right.is_some();
        if left_changed == right_changed {
            return Ok(None);
        }
        let (left, right) = if left_changed {
            let left = delta_left
                .cloned()
                .ok_or_else(|| report!("join refresh without a left delta"))?;
            let left = super::join_state::materialize_join_keys(
                context,
                left,
                &view.key_exprs.left,
                &view.join_keys,
            )?;
            let right = match self
                .lookup_right_rows_for_left_keys(
                    context,
                    view,
                    right_state,
                    &view.join_keys,
                    &left,
                )
                .await
            {
                Ok(frame) => frame,
                Err(_) => return Ok(None),
            };
            (left, right)
        } else {
            let right = delta_right
                .cloned()
                .ok_or_else(|| report!("join refresh without a right delta"))?;
            let right_window = right_window
                .ok_or_else(|| report!("join key change without a right window"))?;
            let right_keys = if view.right_keys.is_empty() {
                &view.join_keys
            } else {
                &view.right_keys
            };
            let contribution = self
                .join_keys_including_before(
                    context,
                    &view.right,
                    right_window,
                    &right,
                    right_keys,
                    &view.key_exprs.right,
                    &view.join_keys,
                )
                .await?;
            let left = match self
                .lookup_left_rows_for_keys(context, view, left_state, contribution, true)
                .await
            {
                Ok(frame) => frame,
                Err(_) => return Ok(None),
            };
            // Re-read all current right matches for the affected left rows.
            // A left row can match several right rows, including unchanged
            // ones; using only the right delta would drop those pairs when the
            // output pair is rewritten.
            let right = match self
                .lookup_right_rows_for_left_keys(
                    context,
                    view,
                    right_state,
                    if view.right_keys.is_empty() {
                        &view.join_keys
                    } else {
                        &view.right_keys
                    },
                    &left,
                )
                .await
            {
                Ok(frame) => frame,
                Err(_) => return Ok(None),
            };
            (left, right)
        };
        let left = apply_side_filter(
            context,
            filter_deletes(left, change_column(&view.left))?,
            &view.left.schema,
            view.left_filter.as_deref(),
        )?;
        let right = apply_side_filter(
            context,
            filter_deletes(right, change_column(&view.right))?,
            &view.right.schema,
            view.right_filter.as_deref(),
        )?;
        Ok(Some((left, right)))
    }

    /// Read the current left rows and all of their current right matches for
    /// a both-sided left-join window.
    ///
    /// The affected left identities are the changed left rows plus the left
    /// rows that reference a changed right join key (old or new).  Reading
    /// those identities by primary key and probing the right side state keeps
    /// the refresh proportional to the delta instead of the view size.
    #[allow(clippy::too_many_arguments)]
    async fn keyed_both_sided_left_join_sides(
        &self,
        context: &SessionContext,
        view: &LeftJoinView,
        left_state: Option<&IvmTable>,
        right_state: Option<&IvmTable>,
        right_window: &SourceWindow,
        delta_left: &DataFrame,
        delta_right: &DataFrame,
    ) -> Result<(DataFrame, DataFrame)> {
        let probe = left_join_probe(view);
        let right_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        let left_pk_names = view.left.primary_keys.clone();
        let left_pk_exprs = left_pk_names
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let right_changed_keys = self
            .join_keys_including_before(
                context,
                &view.right,
                right_window,
                delta_right,
                right_keys,
                &view.key_exprs.right,
                &view.join_keys,
            )
            .await?;
        let left_for_right = self
            .lookup_left_rows_for_keys(
                context,
                &probe,
                left_state,
                right_changed_keys,
                true,
            )
            .await?
            .select(left_pk_exprs.clone())?
            .distinct()?;
        let delta_left_pks = delta_left.clone().select(left_pk_exprs)?.distinct()?;
        let affected_left = delta_left_pks.union(left_for_right)?.distinct()?;
        let left_now = self
            .lookup_source_by_join_keys_null_safe(
                context,
                &view.left,
                affected_left,
                &left_pk_names,
                &left_pk_names,
                false,
            )
            .await?;
        let left_now = apply_side_filter(
            context,
            filter_deletes(left_now, change_column(&view.left))?,
            &view.left.schema,
            view.left_filter.as_deref(),
        )?;
        let right_now = self
            .lookup_right_rows_for_left_keys(
                context,
                &probe,
                right_state,
                right_keys,
                &left_now,
            )
            .await?;
        let right_now = apply_side_filter(
            context,
            filter_deletes(right_now, change_column(&view.right))?,
            &view.right.schema,
            view.right_filter.as_deref(),
        )?;
        Ok((left_now, right_now))
    }

    /// Read the current left and right rows a both-sided full-join window can
    /// touch.  The two one-sided passes share the existing before-image and
    /// join-key probes; their frames are projected to the state payload so the
    /// two passes can be unioned.
    #[allow(clippy::too_many_arguments)]
    async fn keyed_both_sided_full_join_sides(
        &self,
        context: &SessionContext,
        view: &FullJoinView,
        left_state: Option<&IvmTable>,
        right_state: Option<&IvmTable>,
        left_window: &SourceWindow,
        right_window: &SourceWindow,
        delta_left: &DataFrame,
        delta_right: &DataFrame,
    ) -> Result<(DataFrame, DataFrame)> {
        let probe = full_join_probe(view);
        let left_pass = self
            .keyed_one_sided_join_sides(
                context,
                &probe,
                left_state,
                right_state,
                Some(delta_left),
                None,
                Some(right_window),
            )
            .await?
            .ok_or_else(|| report!("full join left pass is unavailable"))?;
        let right_pass = self
            .keyed_one_sided_join_sides(
                context,
                &probe,
                left_state,
                right_state,
                None,
                Some(delta_right),
                Some(right_window),
            )
            .await?
            .ok_or_else(|| report!("full join right pass is unavailable"))?;
        let left_columns = state_payload_columns(left_state, &view.left);
        let right_columns = state_payload_columns(right_state, &view.right);
        let left_now =
            project_frame(left_pass.0.union(right_pass.0)?.distinct()?, &left_columns)?;
        let right_delta = project_frame(
            filter_deletes(delta_right.clone(), change_column(&view.right))?,
            &right_columns,
        )?;
        let right_now = project_frame(
            left_pass
                .1
                .union(right_pass.1)?
                .union(right_delta)?
                .distinct()?,
            &right_columns,
        )?;
        if !view.null_safe {
            // The side state is an optimization; the current source is the
            // authority when a both-sided window changed a key that the state
            // update may not have published yet.
            let right_join_names = if view.right_keys.is_empty() {
                &view.join_keys
            } else {
                &view.right_keys
            };
            let right_changed_keys = self
                .join_keys_including_before(
                    context,
                    &view.right,
                    right_window,
                    delta_right,
                    right_join_names,
                    &view.key_exprs.right,
                    &view.join_keys,
                )
                .await?;
            let left_extra = self
                .lookup_source_by_join_keys(
                    context,
                    &view.left,
                    right_changed_keys,
                    &view.join_keys,
                    &view.join_keys,
                    true,
                )
                .await?;
            let left_extra = apply_side_filter(
                context,
                filter_deletes(left_extra, change_column(&view.left))?,
                &view.left.schema,
                view.left_filter.as_deref(),
            )?;
            let left_extra = project_frame(left_extra, &left_columns)?;
            let left_now =
                project_frame(left_now.union(left_extra)?.distinct()?, &left_columns)?;
            let left_changed_keys = self
                .join_keys_including_before(
                    context,
                    &view.left,
                    left_window,
                    delta_left,
                    &view.join_keys,
                    &view.key_exprs.left,
                    &view.join_keys,
                )
                .await?;
            let right_extra = self
                .lookup_source_by_join_keys(
                    context,
                    &view.right,
                    left_changed_keys,
                    &view.join_keys,
                    &view.join_keys,
                    true,
                )
                .await?;
            let right_extra = apply_side_filter(
                context,
                filter_deletes(right_extra, change_column(&view.right))?,
                &view.right.schema,
                view.right_filter.as_deref(),
            )?;
            let right_extra = project_frame(right_extra, &right_columns)?;
            let right_now =
                project_frame(right_now.union(right_extra)?.distinct()?, &right_columns)?;
            return Ok((left_now, right_now));
        }
        Ok((left_now, right_now))
    }

    /// Ensure and fully re-seed both join side states from the current source
    /// rows.  Rebuilds use this so later keyed lookups cannot see rows from an
    /// older generation.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn sync_full_join_side_states(
        &self,
        view_id: &str,
        left: &IvmTable,
        right: &IvmTable,
        join_keys: &[String],
        right_keys: &[String],
        left_exprs: &[String],
        right_exprs: &[String],
        left_columns: &[String],
        right_columns: &[String],
        null_safe: bool,
    ) -> Result<Vec<String>> {
        let left = left.projected_state_source(left_columns)?;
        let right = right.projected_state_source(right_columns)?;
        let key_exprs_empty = left_exprs
            .iter()
            .chain(right_exprs)
            .all(|expr| expr.is_empty());
        let left_access = super::join_state::join_side_access(
            &left,
            join_keys,
            key_exprs_empty,
            null_safe,
        );
        let right_access = super::join_state::join_side_access(
            &right,
            right_keys,
            key_exprs_empty,
            null_safe,
        );
        let mut commit_ids = Vec::new();
        let left_state = self
            .ensure_join_side_state_for_access(
                view_id,
                &left,
                join_keys,
                StateRole::JoinLeft,
                left_access,
                false,
            )
            .await?;
        if let Some(state) = left_state {
            commit_ids.extend(
                self.sync_join_side_state(&left, &state, join_keys, left_exprs)
                    .await?,
            );
        }
        let right_state = self
            .ensure_join_side_state_for_access(
                view_id,
                &right,
                right_keys,
                StateRole::JoinRight,
                right_access,
                false,
            )
            .await?;
        if let Some(state) = right_state {
            commit_ids.extend(
                self.sync_join_side_state(&right, &state, right_keys, right_exprs)
                    .await?,
            );
        }
        Ok(commit_ids)
    }

    /// Read a source as of a window's before state by primary key.
    ///
    /// This is the same lookup shape used by join side-state maintenance: the
    /// contribution carries only source identities, and the as-of partition
    /// groups are addressed through the shared PK lookup plan.
    pub(crate) async fn lookup_source_before_by_pks(
        &self,
        context: &SessionContext,
        source: &IvmTable,
        window: &SourceWindow,
        contribution: DataFrame,
    ) -> Result<DataFrame> {
        use super::keyed_plan::{
            IVM_STATE_COLUMN_PREFIX, IvmLookupTable, groups_by_bucket,
        };
        let pk_names = source
            .primary_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        if pk_names.is_empty() {
            return Err(report!("join key-change detection needs a keyed source"));
        }
        let bucket_count = source
            .hash_bucket_num
            .parse::<usize>()
            .ok()
            .filter(|count| *count > 1)
            .unwrap_or(1);
        let bucket_columns = source.effective_bucket_columns();
        let route_columns = if bucket_count > 1
            && !bucket_columns.is_empty()
            && bucket_columns
                .iter()
                .all(|column| pk_names.contains(&column.as_str()))
        {
            Some(bucket_columns.to_vec())
        } else {
            None
        };
        let bucket_count = route_columns.as_ref().map_or(1, |_| bucket_count);
        tracing::debug!(
            table = %source.table_name,
            bucket_count,
            routed = route_columns.is_some(),
            ?route_columns,
            "keyed before lookup routing"
        );
        let before_groups = source
            .before_window_groups(&self.client, &window.before_versions)
            .await?;
        let groups = groups_by_bucket(before_groups, bucket_count);
        let provider = IvmLookupTable::columns(
            contribution,
            source.clone(),
            groups,
            source.primary_keys.clone(),
            source.primary_keys.clone(),
            bucket_count,
            route_columns,
            true,
        )
        // The source may be an internal view whose row identity is a NULL
        // group key; the before image must match it.
        .with_null_safe(true);
        let frame = provider.into_dataframe(context).await?;
        let projections = source
            .schema
            .fields()
            .iter()
            .map(|field| {
                column_expr(&format!("{IVM_STATE_COLUMN_PREFIX}{}", field.name()))
                    .alias(field.name())
            })
            .collect::<Vec<_>>();
        Ok(frame.select(projections)?)
    }

    /// The current and before-image join keys of a source window.
    ///
    /// A keyed source update can move a row from one join key to another
    /// without a delete tombstone for the old key.  The unchanged side must be
    /// probed with both keys, otherwise the old match's output row is left
    /// behind.  Keys are returned under the left-side join names.
    pub(crate) async fn join_keys_including_before(
        &self,
        context: &SessionContext,
        source: &IvmTable,
        window: &SourceWindow,
        delta: &DataFrame,
        source_keys: &[String],
        rendered_exprs: &[String],
        join_keys: &[String],
    ) -> Result<DataFrame> {
        let computed = rendered_exprs.iter().any(|expr| !expr.is_empty());
        let key_select = |frame: DataFrame| -> Result<DataFrame> {
            if computed {
                Ok(super::join_state::materialize_join_keys(
                    context,
                    frame,
                    rendered_exprs,
                    join_keys,
                )?
                .select(
                    join_keys
                        .iter()
                        .map(|key| col(key.as_str()))
                        .collect::<Vec<_>>(),
                )?
                .distinct()?)
            } else {
                Ok(frame
                    .select(
                        source_keys
                            .iter()
                            .enumerate()
                            .map(|(index, key)| {
                                col(key.as_str()).alias(join_keys[index].as_str())
                            })
                            .collect::<Vec<_>>(),
                    )?
                    .distinct()?)
            }
        };
        let current = key_select(delta.clone())?;
        let pk_exprs = source
            .primary_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let contribution = delta.clone().select(pk_exprs)?.distinct()?;
        let before = self
            .lookup_source_before_by_pks(context, source, window, contribution)
            .await?;
        let before = key_select(before)?;
        Ok(current.union(before)?.distinct()?)
    }

    /// Materialize a keyed contribution once so its partition values can be
    /// read without executing the affected-key plan a second time.  Returns
    /// the (possibly materialized) frame, the partition restriction, and
    /// whether the frame was materialized.
    async fn materialize_for_partitions(
        &self,
        context: &SessionContext,
        contribution: DataFrame,
        key: &super::keyed_plan::PkLookupKey,
        partitions: &[String],
    ) -> Result<(DataFrame, Option<Vec<(String, Vec<String>)>>, bool)> {
        let Some(pairs) = super::keyed_plan::partition_pairs_for_key(
            key,
            partitions,
            contribution.schema().as_arrow(),
        ) else {
            return Ok((contribution, None, false));
        };
        let batches = contribution.clone().collect().await?;
        if batches.iter().all(|batch| batch.num_rows() == 0) {
            // `read_batches` with no batches loses the schema; keep the lazy
            // contribution when there is nothing to materialize.
            return Ok((contribution, None, false));
        }
        let restriction =
            super::keyed_plan::partition_restriction_from_batches(&batches, &pairs);
        tracing::debug!(
            ?pairs,
            ?restriction,
            "keyed lookup materialized partition values"
        );
        let materialized = context.read_batches(batches)?;
        Ok((materialized, restriction, true))
    }

    /// Probe a source with explicit positional key pairs.
    ///
    /// The contribution columns are renamed to unique probe-only names before
    /// the lookup, so `mapped_input_columns` cannot reinterpret a crossed
    /// pairing (`left.a = right.b`, `left.b = right.a`) as a name-based
    /// reorder when both sides happen to share column names.
    #[allow(clippy::too_many_arguments)]
    async fn lookup_source_by_positional_join_keys(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        contribution: DataFrame,
        input_columns: &[String],
        table_columns: &[String],
        multi_match: bool,
        null_safe: bool,
    ) -> Result<DataFrame> {
        let schema = contribution.schema().as_arrow().clone();
        let mut expressions = Vec::with_capacity(input_columns.len());
        let mut aliases = Vec::with_capacity(input_columns.len());
        for (index, column) in input_columns.iter().enumerate() {
            let mut alias = format!("__ivm_join_probe_{index}");
            while schema.field_with_name(&alias).is_ok()
                || table.schema.field_with_name(&alias).is_ok()
                || aliases.iter().any(|existing: &String| existing == &alias)
            {
                alias.push('_');
            }
            expressions.push(col(column.as_str()).alias(alias.as_str()));
            aliases.push(alias);
        }
        let contribution = contribution.select(expressions)?;
        if null_safe {
            self.lookup_source_by_join_keys_null_safe(
                context,
                table,
                contribution,
                &aliases,
                table_columns,
                multi_match,
            )
            .await
        } else {
            self.lookup_source_by_join_keys(
                context,
                table,
                contribution,
                &aliases,
                table_columns,
                multi_match,
            )
            .await
        }
    }

    /// Read a source/MV as the keyed state for a join.  The contribution keys
    /// are matched to real table PK columns with `arrow::Row`; bucket routing
    /// uses the table's writer bucket columns when they are part of the key.
    ///
    /// A NULL key never matches: SQL `=` keeps NULLs apart.  Group keys and
    /// window partition keys group NULLs together, so their identity lookups
    /// use [`Self::lookup_source_by_join_keys_null_safe`].
    #[doc(hidden)]
    pub async fn lookup_source_by_join_keys(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        contribution: DataFrame,
        input_columns: &[String],
        table_columns: &[String],
        multi_match: bool,
    ) -> Result<DataFrame> {
        self.lookup_source_by_join_keys_with_null_safe(
            context,
            table,
            contribution,
            input_columns,
            table_columns,
            multi_match,
            false,
        )
        .await
    }

    /// Like [`Self::lookup_source_by_join_keys`], but a NULL key matches a
    /// NULL row (`IS NOT DISTINCT FROM`).
    ///
    /// Used for the identity lookups of nullable group and window partition
    /// keys, whose state/MV rows are keyed by those columns.
    #[doc(hidden)]
    pub async fn lookup_source_by_join_keys_null_safe(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        contribution: DataFrame,
        input_columns: &[String],
        table_columns: &[String],
        multi_match: bool,
    ) -> Result<DataFrame> {
        self.lookup_source_by_join_keys_with_null_safe(
            context,
            table,
            contribution,
            input_columns,
            table_columns,
            multi_match,
            true,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn lookup_source_by_join_keys_with_null_safe(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        contribution: DataFrame,
        input_columns: &[String],
        table_columns: &[String],
        multi_match: bool,
        null_safe: bool,
    ) -> Result<DataFrame> {
        if crate::config::options().distributed_keyed_local
            && crate::config::session_factory().is_some()
        {
            // The pinned datafusion-distributed range shuffle cannot nest a
            // keyed plan inside the outer refresh plan: the worker waits for
            // a producer plan the coordinator never publishes.  Plan and run
            // the lookup in a local session, then hand the materialized rows
            // to the outer (possibly distributed) plan as a memory table.
            let local = crate::runtime::refresh_session_local();
            let contribution_schema = Arc::new(contribution.schema().as_arrow().clone());
            let batches = contribution.collect().await?;
            let batches = if batches.is_empty() {
                vec![datafusion::arrow::record_batch::RecordBatch::new_empty(
                    contribution_schema,
                )]
            } else {
                batches
            };
            let local_contribution = local.read_batches(batches)?;
            let local_rows = self
                .lookup_source_by_join_keys_impl(
                    &local,
                    table,
                    local_contribution,
                    input_columns,
                    table_columns,
                    multi_match,
                    None,
                    null_safe,
                )
                .await?;
            let schema = Arc::new(local_rows.schema().as_arrow().clone());
            let batches = local_rows.collect().await?;
            let batches = if batches.is_empty() {
                vec![datafusion::arrow::record_batch::RecordBatch::new_empty(
                    schema,
                )]
            } else {
                batches
            };
            return Ok(context.read_batches(batches)?);
        }
        self.lookup_source_by_join_keys_impl(
            context,
            table,
            contribution,
            input_columns,
            table_columns,
            multi_match,
            None,
            null_safe,
        )
        .await
    }

    /// Like [`Self::lookup_source_by_join_keys`], but only the given range
    /// partitions are listed and read.  The caller must have derived the
    /// restriction from the window (or another complete set of affected
    /// partitions); the lookup keys must carry every partition column.
    pub(crate) async fn lookup_source_by_join_keys_in_partitions(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        contribution: DataFrame,
        input_columns: &[String],
        table_columns: &[String],
        multi_match: bool,
        partitions: &[(String, Vec<String>)],
        null_safe: bool,
    ) -> Result<DataFrame> {
        // The restriction is only sound when the lookup key determines the
        // partition.  A caller that cannot guarantee it gets the full read.
        if !table
            .range_partition_columns
            .iter()
            .all(|column| table_columns.contains(column))
        {
            return self
                .lookup_source_by_join_keys_with_null_safe(
                    context,
                    table,
                    contribution,
                    input_columns,
                    table_columns,
                    multi_match,
                    null_safe,
                )
                .await;
        }
        tracing::debug!(
            table = %table.table_name,
            ?partitions,
            "keyed lookup restricted to window partitions"
        );
        self.lookup_source_by_join_keys_impl(
            context,
            table,
            contribution,
            input_columns,
            table_columns,
            multi_match,
            Some(partitions),
            null_safe,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn lookup_source_by_join_keys_impl(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        contribution: DataFrame,
        input_columns: &[String],
        table_columns: &[String],
        multi_match: bool,
        partitions: Option<&[(String, Vec<String>)]>,
        null_safe: bool,
    ) -> Result<DataFrame> {
        use super::keyed_plan::{
            IVM_STATE_COLUMN_PREFIX, IvmLookupTable, groups_by_bucket,
        };
        let bucket_count = table
            .hash_bucket_num
            .parse::<usize>()
            .ok()
            .filter(|count| *count > 1)
            .unwrap_or(1);
        let routed = contribution;
        let bucket_columns = table.effective_bucket_columns();
        let route_columns = if bucket_count > 1
            && !bucket_columns.is_empty()
            && bucket_columns
                .iter()
                .all(|column| table_columns.iter().any(|key| key == column))
        {
            // Align like key_rows does: when both lists name the same
            // columns, the contribution column for a bucket column is
            // found by name, not by the caller's positional pairing
            // (join keys arrive alphabetically sorted while primary
            // keys keep declaration order).
            let mapped =
                super::keyed_plan::mapped_input_columns(input_columns, table_columns);
            let mut columns = Vec::with_capacity(bucket_columns.len());
            for bucket_column in bucket_columns {
                let position = table_columns
                    .iter()
                    .position(|key| key == bucket_column)
                    .ok_or_else(|| {
                        report!("bucket column {bucket_column} is not a lookup key")
                    })?;
                columns.push(mapped[position].clone());
            }
            Some(columns)
        } else {
            None
        };
        let bucket_count = route_columns.as_ref().map_or(1, |_| bucket_count);
        tracing::debug!(
            table = %table.table_name,
            bucket_count,
            routed = route_columns.is_some(),
            ?route_columns,
            ?table_columns,
            "keyed source lookup routing"
        );
        let partition_key = super::keyed_plan::PkLookupKey::Columns {
            input_columns: input_columns.to_vec(),
            table_columns: table_columns.to_vec(),
            null_safe,
        };
        let (routed, inferred, materialized) = match partitions {
            Some(_) => (routed, None, false),
            None => {
                self.materialize_for_partitions(
                    context,
                    routed,
                    &partition_key,
                    &table.range_partition_columns,
                )
                .await?
            }
        };
        let restriction = partitions
            .map(|restriction| restriction.to_vec())
            .or(inferred);
        let stats_total =
            if restriction.is_some() && super::keyed_plan::partition_stats_enabled() {
                Some(table.current_groups(&self.client).await?.len())
            } else {
                None
            };
        let groups = match &restriction {
            Some(restriction) => {
                table
                    .current_groups_for_partitions(&self.client, restriction)
                    .await?
            }
            None => table.current_groups(&self.client).await?,
        };
        if let Some(total) = stats_total {
            super::keyed_plan::record_partition_stats(
                &table.table_id,
                total,
                groups.len(),
            );
        }
        let groups = groups_by_bucket(groups, bucket_count);
        let provider = IvmLookupTable::columns(
            routed,
            table.clone(),
            groups,
            input_columns.to_vec(),
            table_columns.to_vec(),
            bucket_count,
            route_columns,
            multi_match,
        )
        .with_null_safe(null_safe);
        let provider = if materialized || partitions.is_some() {
            provider.with_prepruned_groups()
        } else {
            provider
        };
        let frame = provider.into_dataframe(context).await?;
        let projections = table
            .schema
            .fields()
            .iter()
            .map(|field| {
                column_expr(&format!("{IVM_STATE_COLUMN_PREFIX}{}", field.name()))
                    .alias(field.name())
            })
            .collect::<Vec<_>>();
        let mut frame = frame.select(projections)?;
        // An unmatched lookup contributes a null right row.  The source's
        // change marker is null on that row, so coalesce it to a live marker;
        // otherwise the generic delete filter would drop the null-padded
        // side and turn a LEFT JOIN into an inner join.
        if let Some(kind) = change_column(table) {
            let kind_expr = column_expr(kind);
            let value =
                datafusion::prelude::when(kind_expr.clone().is_null(), lit("insert"))
                    .otherwise(kind_expr)?;
            frame = frame.with_column(kind, value)?;
        }
        filter_deletes(frame, change_column(table))
    }

    /// Read the output pair rows for affected left/right source keys through
    /// the shared PK lookup plan.  This replaces the full MV scan used by the
    /// pair-state delete path.
    async fn lookup_output_pairs(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        view: &JoinView,
        affected_left: &DataFrame,
        affected_right: &DataFrame,
        right_index: Option<&IvmTable>,
    ) -> Result<DataFrame> {
        let left_columns = view
            .left
            .primary_keys
            .iter()
            .map(|key| left_pk_alias(key))
            .collect::<Vec<_>>();
        let right_columns = view
            .right
            .primary_keys
            .iter()
            .map(|key| right_pk_alias(key))
            .collect::<Vec<_>>();
        let left = self
            .lookup_output_side(
                context,
                table,
                affected_left,
                &view.left.primary_keys,
                &left_columns,
            )
            .await?;
        let right = if let Some(index) = right_index {
            // The right-key index is narrow: resolve the matching pair
            // identities first, then read the full output rows by pair key.
            let right_pairs = self
                .lookup_output_side(
                    context,
                    index,
                    affected_right,
                    &view.right.primary_keys,
                    &right_columns,
                )
                .await?;
            let pair_keys = left_columns
                .iter()
                .chain(right_columns.iter())
                .cloned()
                .collect::<Vec<_>>();
            self.lookup_output_side(context, table, &right_pairs, &pair_keys, &pair_keys)
                .await?
        } else {
            self.lookup_output_side(
                context,
                table,
                affected_right,
                &view.right.primary_keys,
                &right_columns,
            )
            .await?
        };
        let pairs = left.union(right)?.distinct()?;
        filter_deletes(pairs, change_column(table))
    }

    pub(crate) async fn lookup_output_side(
        &self,
        context: &SessionContext,
        table: &IvmTable,
        input: &DataFrame,
        input_columns: &[String],
        table_columns: &[String],
    ) -> Result<DataFrame> {
        use super::keyed_plan::{
            IVM_STATE_COLUMN_PREFIX, IvmLookupTable, groups_by_bucket,
        };
        let empty =
            context.read_batches(vec![RecordBatch::new_empty(table.schema.clone())])?;
        if input_columns.is_empty() || table_columns.is_empty() {
            return Ok(empty);
        }
        let bucket_count = table
            .hash_bucket_num
            .parse::<usize>()
            .ok()
            .filter(|count| *count > 1)
            .unwrap_or(1);
        let bucket_columns = table.effective_bucket_columns();
        let route_columns = if bucket_count > 1
            && !bucket_columns.is_empty()
            && bucket_columns
                .iter()
                .all(|column| table_columns.iter().any(|key| key == column))
        {
            // Same alignment as key_rows: name-based when both lists
            // name the same columns, positional for aliased keys.
            let mapped =
                super::keyed_plan::mapped_input_columns(input_columns, table_columns);
            let mut columns = Vec::with_capacity(bucket_columns.len());
            for bucket_column in bucket_columns {
                let position = table_columns
                    .iter()
                    .position(|key| key == bucket_column)
                    .ok_or_else(|| {
                        report!("bucket column {bucket_column} is not an output key")
                    })?;
                columns.push(mapped[position].clone());
            }
            Some(columns)
        } else {
            None
        };
        let bucket_count = route_columns.as_ref().map_or(1, |_| bucket_count);
        let key = super::keyed_plan::PkLookupKey::Columns {
            input_columns: input_columns.to_vec(),
            table_columns: table_columns.to_vec(),
            // Join output pairs are keyed by non-nullable source identities.
            null_safe: false,
        };
        let (input, inferred, materialized) = self
            .materialize_for_partitions(
                context,
                input.clone(),
                &key,
                &table.range_partition_columns,
            )
            .await?;
        let groups = match &inferred {
            Some(restriction) => {
                table
                    .current_groups_for_partitions(&self.client, restriction)
                    .await?
            }
            None => table.current_groups(&self.client).await?,
        };
        let groups = groups_by_bucket(groups, bucket_count);
        let provider = IvmLookupTable::columns(
            input.clone(),
            table.clone(),
            groups,
            input_columns.to_vec(),
            table_columns.to_vec(),
            bucket_count,
            route_columns,
            true,
        )
        // The lookup key is the row identity of the join output, which may
        // contain a NULL key from an internal view.
        .with_null_safe(true);
        let provider = if materialized {
            provider.with_prepruned_groups()
        } else {
            provider
        };
        let frame = provider.into_dataframe(context).await?;
        let projections = table
            .schema
            .fields()
            .iter()
            .map(|field| {
                column_expr(&format!("{IVM_STATE_COLUMN_PREFIX}{}", field.name()))
                    .alias(field.name())
            })
            .collect::<Vec<_>>();
        Ok(frame.select(projections)?)
    }

    /// Read only the right-side state rows whose join keys occur in the left
    /// delta.  The lookup is a physical plan: contribution keys are routed to
    /// the side state's hash buckets (natural columns or the hidden binary
    /// key) and matched with multi-match semantics (one left key may have many
    /// right rows).
    async fn lookup_join_right_state(
        &self,
        context: &SessionContext,
        view: &JoinView,
        right_state: &IvmTable,
        delta_left: &DataFrame,
    ) -> Result<Option<DataFrame>> {
        use super::keyed_plan::{
            IVM_STATE_COLUMN_PREFIX, IvmLookupTable, groups_by_bucket,
        };
        let right_join_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        // The encoded key is positional; only the key types have to agree
        // with the right source the state was encoded from.  A join with
        // differently named keys on the two sides still shares the encoding.
        // A computed key has a synthetic name and no source column, but the
        // state was encoded from its rendered expression, so no type check is
        // possible (or needed).
        if view.key_exprs.right.iter().all(|expr| expr.is_empty()) {
            for (left, right) in view.join_keys.iter().zip(right_join_keys) {
                let (Ok(left_field), Ok(right_field)) = (
                    view.left.schema.field_with_name(left),
                    view.right.schema.field_with_name(right),
                ) else {
                    return Ok(None);
                };
                if left_field.data_type() != right_field.data_type() {
                    return Ok(None);
                }
            }
        }
        let contribution = if view.key_exprs.left.iter().any(|expr| !expr.is_empty()) {
            super::join_state::materialize_join_keys(
                context,
                delta_left.clone(),
                &view.key_exprs.left,
                &view.join_keys,
            )?
        } else {
            delta_left.clone()
        };
        let natural = right_state
            .schema
            .field_with_name(super::join_state::IVM_JOIN_KEY_COLUMN)
            .is_err();
        let contribution = contribution
            .select(
                view.join_keys
                    .iter()
                    .map(|key| col(key.as_str()))
                    .collect::<Vec<_>>(),
            )?
            .distinct()?;
        let contribution = if natural {
            // The right state is keyed by the right-side names; rename the
            // left delta's keys before routing so the bucket hash and the
            // lookup key use the same columns.
            contribution
                .select(
                    view.join_keys
                        .iter()
                        .enumerate()
                        .map(|(index, key)| {
                            col(key.as_str()).alias(right_join_keys[index].as_str())
                        })
                        .collect::<Vec<_>>(),
                )?
                .distinct()?
        } else {
            encode_join_key_frame(context, contribution, &view.left, &view.join_keys)?
        };
        let bucket_count = if natural {
            if right_state.bucket_columns == *right_join_keys {
                right_state
                    .hash_bucket_num
                    .parse::<usize>()
                    .ok()
                    .filter(|count| *count > 1)
                    .unwrap_or(1)
            } else {
                1
            }
        } else if right_state.bucket_columns.len() == 1
            && right_state.bucket_columns[0] == super::join_state::IVM_JOIN_KEY_COLUMN
        {
            right_state
                .hash_bucket_num
                .parse::<usize>()
                .ok()
                .filter(|count| *count > 1)
                .unwrap_or(1)
        } else {
            1
        };
        let partition_columns = if natural {
            right_state.range_partition_columns.clone()
        } else {
            plain_join_partition_columns(view, JoinSide::Right, right_state)
        };
        let key = if natural {
            super::keyed_plan::PkLookupKey::Columns {
                input_columns: right_join_keys.to_vec(),
                table_columns: right_join_keys.to_vec(),
                null_safe: view.null_safe,
            }
        } else {
            super::keyed_plan::PkLookupKey::BinaryRow {
                column: super::join_state::IVM_JOIN_KEY_COLUMN.to_string(),
            }
        };
        let (contribution, inferred, materialized) = self
            .materialize_for_partitions(context, contribution, &key, &partition_columns)
            .await?;
        let groups = match &inferred {
            Some(restriction) => {
                right_state
                    .current_groups_for_partitions(&self.client, restriction)
                    .await?
            }
            None => right_state.current_groups(&self.client).await?,
        };
        let groups = groups_by_bucket(groups, bucket_count);
        let provider = if natural {
            IvmLookupTable::columns(
                contribution,
                right_state.clone(),
                groups,
                right_join_keys.to_vec(),
                right_join_keys.to_vec(),
                bucket_count,
                (bucket_count > 1).then(|| right_join_keys.to_vec()),
                true,
            )
            .with_null_safe(view.null_safe)
        } else {
            IvmLookupTable::binary(
                contribution,
                right_state.clone(),
                groups,
                super::join_state::IVM_JOIN_KEY_COLUMN.to_string(),
                bucket_count,
                true,
                partition_columns,
            )
        };
        let provider = if materialized {
            provider.with_prepruned_groups()
        } else {
            provider
        };
        let frame = provider.into_dataframe(context).await?;
        let right_columns = right_state
            .schema
            .fields()
            .iter()
            .filter(|field| {
                natural || field.name() != super::join_state::IVM_JOIN_KEY_COLUMN
            })
            .map(|field| {
                column_expr(&format!("{IVM_STATE_COLUMN_PREFIX}{}", field.name()))
                    .alias(field.name())
            })
            .collect::<Vec<_>>();
        let frame = frame.select(right_columns)?;
        Ok(Some(filter_deletes(frame, change_column(&view.right))?))
    }
}

/// The largest epoch among a table's current rows, including changelog
/// tombstones.
///
/// A mirror state (the join pair index, the split-target state) holds the
/// same rows as its output MV, epochs included, and every refresh appends the
/// same delta frame to both (mirror first, output last).  Using the raw rows
/// matters for delete-only windows: the surviving rows need not advance their
/// maximum epoch, while the delete tombstone written at the new epoch does.
async fn max_table_epoch(runtime: &IvmRuntime, table: &IvmTable) -> Result<Option<i64>> {
    let context = refresh_session_local();
    let provider = runtime.table_provider_raw(table);
    let frame = context.read_table(Arc::new(provider))?;
    if frame
        .schema()
        .field_with_name(None, IVM_EPOCH_COLUMN)
        .is_err()
    {
        return Ok(None);
    }
    // The epoch column is Int64 in every MV schema this crate builds.
    let frame = frame.select(vec![col(IVM_EPOCH_COLUMN)])?;
    let mut maximum: Option<i64> = None;
    for batch in frame.collect().await? {
        if let Some(values) = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
        {
            for value in values.values() {
                maximum = Some(maximum.map_or(*value, |current| current.max(*value)));
            }
        }
    }
    Ok(maximum)
}

/// Whether a mirror's raw epoch watermark differs from its output's.  Either
/// side being ahead means the mirror cannot be reused until it is resynced.
fn mirror_epoch_mismatch(mirror: Option<i64>, output: Option<i64>) -> bool {
    match (mirror, output) {
        (None, None) => false,
        (Some(mirror), Some(output)) => mirror != output,
        _ => true,
    }
}

impl IvmRuntime {
    /// Whether a mirror state table is out of sync with its output MV.
    ///
    /// `append_join_rows` writes the mirror before the output, so a crash can
    /// leave the mirror ahead of the output; a crash after the output's plan
    /// checkpoint can leave it behind.  The pending-epoch protocol resumes a
    /// complete plan or replays an incomplete window before this check runs,
    /// so this check catches the residual divergence between the mirror and
    /// output (including a delete-only window, whose surviving rows keep an
    /// older epoch but whose tombstone advances the raw watermark).
    async fn mirror_state_stale(
        &self,
        mirror: &IvmTable,
        output: &IvmTable,
    ) -> Result<bool> {
        let output_files = output.current_files(&self.client).await?;
        let mirror_files = mirror.current_files(&self.client).await?;
        if output_files.is_empty() && mirror_files.is_empty() {
            return Ok(false);
        }
        if output_files.is_empty() || mirror_files.is_empty() {
            return Ok(true);
        }
        if self.mirror_is_synced(mirror, output).await? {
            return Ok(false);
        }
        let stale = mirror_epoch_mismatch(
            max_table_epoch(self, mirror).await?,
            max_table_epoch(self, output).await?,
        );
        if !stale {
            self.remember_mirror_synced(mirror, output).await;
        }
        Ok(stale)
    }
}

impl IvmRuntime {
    /// Write a join refresh output and, when configured, its keyed output
    /// state table.  The state table has the same schema and primary keys as
    /// the MV, so the pair state can be used as a lookup source by a later
    /// keyed merge plan.
    async fn append_join_rows(
        &self,
        output: &IvmTable,
        state: Option<&IvmTable>,
        pair_index: Option<&IvmTable>,
        frame: DataFrame,
    ) -> Result<Vec<String>> {
        // Auxiliary state first: the target commit is the last write of the
        // refresh, so a persisted commit plan that reaches the target covers
        // every state table too.
        let mut commit_ids = Vec::new();
        if let Some(index) = pair_index {
            // The pair index is a narrow right-key -> pair-identity index;
            // the output payload stays in the target/state table.
            let fields = index
                .schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>();
            let rows = project_frame(frame.clone(), &fields)?;
            let index_written = append_dataframe(index, &self.client, rows).await?;
            commit_ids.extend(index_written.commit_ids);
        }
        if let Some(state) = state {
            let state_written =
                append_dataframe(state, &self.client, frame.clone()).await?;
            commit_ids.extend(state_written.commit_ids);
        }
        let written = append_dataframe(output, &self.client, frame).await?;
        let wrote_output = !written.commit_ids.is_empty();
        commit_ids.extend(written.commit_ids);
        if wrote_output {
            if let Some(index) = pair_index {
                self.remember_mirror_synced(index, output).await;
            }
            if let Some(state) = state {
                self.remember_mirror_synced(state, output).await;
            }
        }
        Ok(commit_ids)
    }

    /// Mirror the current logical output into a newly attached state table.
    async fn sync_join_state(
        &self,
        output: &IvmTable,
        state: &IvmTable,
    ) -> Result<Vec<String>> {
        let context = refresh_session_local();
        let frame = self.current_table_frame(&context, output)?;
        state.truncate(&self.client).await?;
        let commit_ids = append_dataframe(state, &self.client, frame)
            .await?
            .commit_ids;
        self.remember_mirror_synced(state, output).await;
        Ok(commit_ids)
    }

    async fn ensure_join_state(
        &self,
        output: &IvmTable,
        state: Option<&IvmTable>,
    ) -> Result<Vec<String>> {
        let Some(state) = state else {
            return Ok(Vec::new());
        };
        if self.mirror_state_stale(state, output).await? {
            self.sync_join_state(output, state).await
        } else {
            Ok(Vec::new())
        }
    }

    /// Create or reuse the right-key pair index for a keyed join output.
    ///
    /// The output MV is bucketed by the left pair-key prefix.  This index
    /// repeats the same output rows with the right source identities first, so
    /// a right-key delete lookup can use its bucket and PK index instead of
    /// scanning every left bucket.
    async fn ensure_join_pair_index(
        &self,
        view: &JoinView,
        output: &IvmTable,
    ) -> Result<(Option<IvmTable>, Vec<String>)> {
        if view.left.primary_keys.is_empty() || view.right.primary_keys.is_empty() {
            return Ok((None, Vec::new()));
        }
        if output
            .schema
            .field_with_name(&right_pk_alias(&view.right.primary_keys[0]))
            .is_err()
            || output
                .schema
                .field_with_name(&left_pk_alias(&view.left.primary_keys[0]))
                .is_err()
        {
            return Ok((None, Vec::new()));
        }
        let mut primary_keys = view
            .right
            .primary_keys
            .iter()
            .map(|key| right_pk_alias(key))
            .collect::<Vec<_>>();
        primary_keys.extend(view.left.primary_keys.iter().map(|key| left_pk_alias(key)));
        let bucket_columns = view
            .right
            .primary_keys
            .iter()
            .map(|key| right_pk_alias(key))
            .collect::<Vec<_>>();
        // The index only maps the right key to the pair identity.  The output
        // payload is read from the MV after the index resolves the identities.
        let mut schema_fields = bucket_columns.clone();
        schema_fields.extend(view.left.primary_keys.iter().map(|key| left_pk_alias(key)));
        schema_fields.push(IVM_ROW_KINDS_COLUMN.to_string());
        schema_fields.push(IVM_EPOCH_COLUMN.to_string());
        let schema = project_schema(&output.schema, &schema_fields)?;
        if let Some(existing) = self
            .metadata()
            .get_state(&view.view_id, StateRole::JoinPairIndex)
            .await?
        {
            let table = self.open_table_by_id(&existing.table_id).await?;
            if table.matches_state_layout(&schema, &primary_keys, &output.hash_bucket_num)
            {
                if self.mirror_state_stale(&table, output).await? {
                    // Repair a mirror that is ahead or behind the output
                    // before using its right-key rows for the next lookup.
                    let ids = self.sync_join_pair_index(output, &table).await?;
                    return Ok((Some(table), ids));
                }
                return Ok((Some(table), Vec::new()));
            }
            self.metadata
                .unregister_state(&view.view_id, StateRole::JoinPairIndex)
                .await?;
            let _ = self
                .client()
                .drop_table(&table.table_name, &table.namespace)
                .await;
        }
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let mut options = IvmTableOptions::new(
            format!("{}__ivm_right_index_{suffix}", output.table_name),
            format!("{}__ivm_right_index_{suffix}", output.table_path),
            schema,
        )
        .with_namespace(output.namespace.clone())
        .with_primary_keys(primary_keys)
        .with_bucket_columns(bucket_columns)
        .with_file_format(output.file_format);
        if options.schema.field_with_name(IVM_ROW_KINDS_COLUMN).is_ok() {
            options = options.with_cdc_column(IVM_ROW_KINDS_COLUMN);
        }
        options.hash_bucket_num = output.hash_bucket_num.clone();
        let index = self.create_table(options).await?;
        self.metadata()
            .register_state(&view.view_id, StateRole::JoinPairIndex, &index)
            .await?;
        if !output.current_files(&self.client).await?.is_empty() {
            let ids = self.sync_join_pair_index(output, &index).await?;
            return Ok((Some(index), ids));
        }
        Ok((Some(index), Vec::new()))
    }

    async fn sync_join_pair_index(
        &self,
        output: &IvmTable,
        index: &IvmTable,
    ) -> Result<Vec<String>> {
        let context = refresh_session_local();
        let frame = self.current_table_frame(&context, output)?;
        let fields = index
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        let frame = project_frame(frame, &fields)?;
        index.truncate(&self.client).await?;
        let commit_ids = append_dataframe(index, &self.client, frame)
            .await?
            .commit_ids;
        self.remember_mirror_synced(index, output).await;
        Ok(commit_ids)
    }

    /// Persist a join view spec (idempotent).
    pub async fn register_join_view(&self, view: &JoinView) -> Result<()> {
        let mut tables = vec![(StateRole::Mv, &view.output)];
        if let Some(state) = &view.state {
            tables.push((StateRole::State, state));
        }
        self.register_state_tables(&view.view_id, &tables).await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh an inner equi-join view over two append-only sources.
    ///
    /// Returns the epoch written, or `None` when neither source had new rows.
    /// Each refresh appends `ΔL ⋈ R_before + L_before ⋈ ΔR + ΔL ⋈ ΔR`, so the
    /// accumulated output equals `L_now ⋈ R_now`; `R_before`/`L_before` are
    /// read as of each side's cursor with the as-of API (P0-1). Join keys and
    /// payload columns may be of any equality-comparable type.
    pub async fn refresh_join(&self, view: &JoinView) -> Result<Option<i64>> {
        self.register_join_view(view).await?;
        validate_join_view(view)?;
        let keyed = join_is_keyed(view);
        if !keyed {
            ensure_append_only(&view.left, &view.view_id)?;
            ensure_append_only(&view.right, &view.view_id)?;
            // The append-only decomposition reads one as-of before state per
            // side; that only stays consistent for a single partition.
            self.ensure_unpartitioned(&view.left).await?;
            self.ensure_unpartitioned(&view.right).await?;
        }

        let left_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.left,
                view.left_filter.as_deref(),
            )
            .await?;
        let right_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.right,
                view.right_filter.as_deref(),
            )
            .await?;
        if left_window.added_files.is_empty() && right_window.added_files.is_empty() {
            return Ok(None);
        }

        let identity = left_window
            .identity
            .iter()
            .chain(right_window.identity.iter())
            .cloned()
            .collect::<Vec<_>>();
        let record = match self
            .begin_window(&view.view_id, &identity, &view.output)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, left_window.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_window.cursors)
                    .await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        commit_ids.extend(
            self.ensure_join_state(&view.output, view.state.as_ref())
                .await?,
        );
        let (pair_index, pair_index_ids) = if keyed {
            self.ensure_join_pair_index(view, &view.output).await?
        } else {
            (None, Vec::new())
        };
        commit_ids.extend(pair_index_ids);
        let right_join_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        // Keep only the source columns this view reads in the side state
        // instead of copying the whole (possibly wide) source schema.
        let left_state_source =
            view.left.projected_state_source(&join_side_state_columns(
                &view.left,
                &view.join_keys,
                &view.key_exprs.left,
                &view.left_value,
                &view.output_columns,
                JoinSide::Left,
                view.left_filter.as_deref(),
            )?)?;
        let right_state_source =
            view.right.projected_state_source(&join_side_state_columns(
                &view.right,
                right_join_keys,
                &view.key_exprs.right,
                &view.right_value,
                &view.output_columns,
                JoinSide::Right,
                view.right_filter.as_deref(),
            )?)?;
        let left_changed = !left_window.added_files.is_empty();
        let right_changed = !right_window.added_files.is_empty();
        let key_exprs_empty = view
            .key_exprs
            .left
            .iter()
            .chain(&view.key_exprs.right)
            .all(|expr| expr.is_empty());
        let left_access = super::join_state::join_side_access(
            &view.left,
            &view.join_keys,
            key_exprs_empty,
            view.null_safe,
        );
        let right_access = super::join_state::join_side_access(
            &view.right,
            right_join_keys,
            key_exprs_empty,
            view.null_safe,
        );
        let mut left_side_state = if keyed {
            self.ensure_join_side_state_for_access(
                &view.view_id,
                &left_state_source,
                &view.join_keys,
                StateRole::JoinLeft,
                left_access,
                false,
            )
            .await?
        } else {
            None
        };
        let mut right_side_state = if keyed {
            self.ensure_join_side_state_for_access(
                &view.view_id,
                &right_state_source,
                right_join_keys,
                StateRole::JoinRight,
                right_access,
                false,
            )
            .await?
        } else {
            None
        };
        // A side state is only consulted when the opposite side changes: a
        // left delta probes the right state, and vice versa.  Seeding an
        // empty side state from its full source is therefore unnecessary on a
        // window that never changes the opposite side, and can be deferred
        // until such a window actually arrives.  Once a side state exists it
        // stays current by applying its own deltas.
        let left_state_empty = match &left_side_state {
            Some(state) => state.current_files(&self.client).await?.is_empty(),
            None => false,
        };
        if left_state_empty && !right_changed {
            left_side_state = None;
        } else if let Some(state) = &left_side_state {
            let ids = if left_state_empty {
                let ids = self
                    .sync_join_side_state(
                        &left_state_source,
                        state,
                        &view.join_keys,
                        &view.key_exprs.left,
                    )
                    .await?;
                if left_changed {
                    self.warm_join_side_source_index(&left_state_source, &left_window)
                        .await?;
                }
                ids
            } else if left_changed {
                self.apply_join_side_delta(
                    &left_state_source,
                    state,
                    &left_window,
                    &view.join_keys,
                    &view.key_exprs.left,
                )
                .await?
            } else {
                Vec::new()
            };
            commit_ids.extend(ids);
        }
        let right_state_empty = match &right_side_state {
            Some(state) => state.current_files(&self.client).await?.is_empty(),
            None => false,
        };
        if right_state_empty && !left_changed {
            right_side_state = None;
        } else if let Some(state) = &right_side_state {
            let ids = if right_state_empty {
                let ids = self
                    .sync_join_side_state(
                        &right_state_source,
                        state,
                        right_join_keys,
                        &view.key_exprs.right,
                    )
                    .await?;
                if right_changed {
                    self.warm_join_side_source_index(&right_state_source, &right_window)
                        .await?;
                }
                ids
            } else if right_changed {
                self.apply_join_side_delta(
                    &right_state_source,
                    state,
                    &right_window,
                    right_join_keys,
                    &view.key_exprs.right,
                )
                .await?
            } else {
                Vec::new()
            };
            commit_ids.extend(ids);
        }
        self.checkpoint_epoch_states(&record).await?;
        let context = refresh_session_local();
        if keyed {
            let delta_left = materialize_frame(
                &context,
                self.groups_table_frame(
                    &context,
                    &view.left,
                    left_window.added_files.clone(),
                )?,
            )
            .await?;
            let delta_right = materialize_frame(
                &context,
                self.groups_table_frame(
                    &context,
                    &view.right,
                    right_window.added_files.clone(),
                )?,
            )
            .await?;
            let left_changed = !left_window.added_files.is_empty();
            let right_changed = !right_window.added_files.is_empty();
            let left_delta = apply_side_filter(
                &context,
                filter_deletes(delta_left.clone(), change_column(&view.left))?,
                &view.left.schema,
                view.left_filter.as_deref(),
            )?;
            let right_delta = apply_side_filter(
                &context,
                filter_deletes(delta_right.clone(), change_column(&view.right))?,
                &view.right.schema,
                view.right_filter.as_deref(),
            )?;
            // A computed join key is materialized under its key name before
            // the keyed side lookups and the keyed join projection.
            let left_delta = super::join_state::materialize_join_keys(
                &context,
                left_delta,
                &view.key_exprs.left,
                &view.join_keys,
            )?;
            let right_delta = super::join_state::materialize_join_keys(
                &context,
                right_delta,
                &view.key_exprs.right,
                right_join_keys,
            )?;

            let full_left = || -> Result<DataFrame> {
                let frame = if let Some(state) = &left_side_state {
                    self.current_table_frame(&context, state)?
                } else {
                    self.current_table_frame(&context, &view.left)?
                };
                apply_side_filter(
                    &context,
                    filter_deletes(frame, change_column(&view.left))?,
                    &view.left.schema,
                    view.left_filter.as_deref(),
                )
            };
            let full_right = || -> Result<DataFrame> {
                let frame = if let Some(state) = &right_side_state {
                    self.current_table_frame(&context, state)?
                } else {
                    self.current_table_frame(&context, &view.right)?
                };
                apply_side_filter(
                    &context,
                    filter_deletes(frame, change_column(&view.right))?,
                    &view.right.schema,
                    view.right_filter.as_deref(),
                )
            };

            // Both sides are keyed and use plain key columns: the changed
            // rows are the deltas, and the opposite side is read by the
            // delta's join keys.  This avoids a full read of either state.
            let fast =
                !view.left.primary_keys.is_empty() && !view.right.primary_keys.is_empty();
            let empty_left = context
                .read_batches(vec![RecordBatch::new_empty(view.left.schema.clone())])?;
            let empty_right = context
                .read_batches(vec![RecordBatch::new_empty(view.right.schema.clone())])?;
            let fast_current = if fast {
                let left_changed_rows = if left_changed {
                    left_delta.clone()
                } else {
                    empty_left.clone()
                };
                let right_changed_rows = if right_changed {
                    right_delta.clone()
                } else {
                    empty_right.clone()
                };
                let right_for_left = if left_changed {
                    let filtered = apply_side_filter(
                        &context,
                        self.lookup_right_rows_for_left_keys(
                            &context,
                            view,
                            right_side_state.as_ref(),
                            right_join_keys,
                            &delta_left,
                        )
                        .await?,
                        &view.right.schema,
                        view.right_filter.as_deref(),
                    )?;
                    with_computed_keys(
                        &context,
                        filtered,
                        &view.key_exprs.right,
                        right_join_keys,
                    )?
                } else {
                    empty_right.clone()
                };
                let left_for_right = if right_changed {
                    let filtered = apply_side_filter(
                        &context,
                        self.lookup_left_rows_for_right_keys(
                            &context,
                            view,
                            left_side_state.as_ref(),
                            &delta_right,
                        )
                        .await?,
                        &view.left.schema,
                        view.left_filter.as_deref(),
                    )?;
                    with_computed_keys(
                        &context,
                        filtered,
                        &view.key_exprs.left,
                        &view.join_keys,
                    )?
                } else {
                    empty_left.clone()
                };
                let current = keyed_join_projection(
                    &context,
                    left_changed_rows,
                    right_for_left,
                    &view.parts(),
                    JoinType::Inner,
                )?
                .union(keyed_join_projection(
                    &context,
                    left_for_right,
                    right_changed_rows,
                    &view.parts(),
                    JoinType::Inner,
                )?)?
                .distinct()?;
                Some(materialize_frame(&context, current).await?)
            } else {
                None
            };

            // One-sided non-fast windows still avoid the unchanged side's
            // full state; both-sided non-fast windows fall back to the full
            // inclusion-exclusion reads.
            let (left_now, right_now) = if fast {
                (empty_left.clone(), empty_right.clone())
            } else {
                let left_now = if left_changed && !right_changed {
                    left_delta.clone()
                } else if right_changed && !left_changed {
                    let mut lookup = self
                        .lookup_join_left_state(
                            &context,
                            view,
                            left_side_state.as_ref(),
                            &delta_right,
                        )
                        .await?;
                    if let Some(frame) = lookup.take() {
                        apply_side_filter(
                            &context,
                            frame,
                            &view.left.schema,
                            view.left_filter.as_deref(),
                        )?
                    } else {
                        full_left()?
                    }
                } else {
                    full_left()?
                };
                let right_now = if right_changed && !left_changed {
                    right_delta.clone()
                } else if left_changed && !right_changed {
                    let mut lookup = None;
                    if let Some(right_state) = &right_side_state {
                        lookup = self
                            .lookup_join_right_state(
                                &context,
                                view,
                                right_state,
                                &delta_left,
                            )
                            .await?;
                    } else if !view.right.primary_keys.is_empty()
                        && !right_access.needs_state()
                    {
                        let keys = view
                            .join_keys
                            .iter()
                            .map(|key| col(key.as_str()))
                            .collect::<Vec<_>>();
                        let contribution = delta_left.clone().select(keys)?.distinct()?;
                        lookup = Some(
                            self.lookup_source_by_positional_join_keys(
                                &context,
                                &view.right,
                                contribution,
                                &view.join_keys,
                                right_join_keys,
                                true,
                                view.null_safe,
                            )
                            .await?,
                        );
                    }
                    if let Some(frame) = lookup {
                        apply_side_filter(
                            &context,
                            frame,
                            &view.right.schema,
                            view.right_filter.as_deref(),
                        )?
                    } else {
                        full_right()?
                    }
                } else {
                    full_right()?
                };
                (left_now, right_now)
            };
            let left_key_names = view
                .left
                .primary_keys
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            let right_key_names = view
                .right
                .primary_keys
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            let left_key_exprs = left_key_names
                .iter()
                .map(|key| col(*key))
                .collect::<Vec<_>>();
            let right_key_exprs = right_key_names
                .iter()
                .map(|key| col(*key))
                .collect::<Vec<_>>();

            // Pairs whose left or right row changed in this window.
            let affected_left = delta_left.select(left_key_exprs.clone())?.distinct()?;
            let affected_right =
                delta_right.select(right_key_exprs.clone())?.distinct()?;
            let pairs = self
                .lookup_output_pairs(
                    &context,
                    view.state.as_ref().unwrap_or(&view.output),
                    view,
                    &affected_left,
                    &affected_right,
                    pair_index.as_ref(),
                )
                .await?;
            let pairs = materialize_frame(&context, pairs).await?;
            let current = if let Some(current) = fast_current {
                current
            } else {
                let left_rows = left_now.clone().join(
                    affected_left.clone(),
                    JoinType::LeftSemi,
                    &left_key_names,
                    &left_key_names,
                    None,
                )?;
                let right_rows = right_now.clone().join(
                    affected_right.clone(),
                    JoinType::LeftSemi,
                    &right_key_names,
                    &right_key_names,
                    None,
                )?;

                // The current matches of the affected rows, deduplicated for
                // pairs whose both sides changed.
                keyed_join_projection(
                    &context,
                    left_rows,
                    right_now,
                    &view.parts(),
                    JoinType::Inner,
                )?
                .union(keyed_join_projection(
                    &context,
                    left_now,
                    right_rows,
                    &view.parts(),
                    JoinType::Inner,
                )?)?
                .distinct()?
            };

            let pair_keys = view
                .left
                .primary_keys
                .iter()
                .map(|key| left_pk_alias(key))
                .chain(
                    view.right
                        .primary_keys
                        .iter()
                        .map(|key| right_pk_alias(key)),
                )
                .collect::<Vec<_>>();
            let pair_exprs = pair_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();

            // Pair rows already written by this epoch make a replay a no-op.
            let already = pairs
                .clone()
                .filter(col(IVM_EPOCH_COLUMN).eq(lit(epoch)))?
                .select(pair_exprs.clone())?
                .distinct()?;
            let inserts = null_safe_identity_join(
                &context,
                current,
                already,
                &pair_keys,
                JoinType::LeftAnti,
            )?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;

            // Retract the previous pairs of the affected rows; rows written by
            // this epoch are kept so a replay is idempotent.
            let active = pairs
                .clone()
                .filter(col(IVM_EPOCH_COLUMN).not_eq(lit(epoch)))?;
            let deletes = active
                .select(keyed_join_output_columns(
                    &view.parts(),
                    IdentitySource::Stored,
                )?)?
                .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
                .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;

            // Delete rows must arrive before the replacement insert of the
            // same pair for merge-on-read.
            let mut sort_exprs = pair_exprs;
            sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
            commit_ids.extend(
                self.append_join_rows(
                    &view.output,
                    view.state.as_ref(),
                    pair_index.as_ref(),
                    collapse_update_deletes(
                        &self.metadata,
                        &context,
                        &view.output,
                        inserts,
                        deletes,
                    )
                    .await?
                    .sort_by(sort_exprs)?,
                )
                .await?,
            );
        } else {
            let left_delta = self.groups_table_frame(
                &context,
                &view.left,
                left_window.added_files.clone(),
            )?;
            let right_delta = self.groups_table_frame(
                &context,
                &view.right,
                right_window.added_files.clone(),
            )?;
            let left_before = self
                .before_window_table_frame(
                    &context,
                    &view.left,
                    &left_window.before_versions,
                )
                .await?;
            let right_before = self
                .before_window_table_frame(
                    &context,
                    &view.right,
                    &right_window.before_versions,
                )
                .await?;

            let left_filtered = |frame: DataFrame| {
                apply_side_filter(
                    &context,
                    frame,
                    &view.left.schema,
                    view.left_filter.as_deref(),
                )
            };
            let right_filtered = |frame: DataFrame| {
                apply_side_filter(
                    &context,
                    frame,
                    &view.right.schema,
                    view.right_filter.as_deref(),
                )
            };
            let terms = [
                join_projection(
                    &context,
                    left_filtered(left_delta.clone())?,
                    right_filtered(right_before)?,
                    view,
                )?,
                join_projection(
                    &context,
                    left_filtered(left_before)?,
                    right_filtered(right_delta.clone())?,
                    view,
                )?,
                join_projection(
                    &context,
                    left_filtered(left_delta)?,
                    right_filtered(right_delta)?,
                    view,
                )?,
            ];
            let mut combined = terms[0].clone();
            for term in &terms[1..] {
                combined = combined.union(term.clone())?;
            }
            commit_ids.extend(
                self.append_join_rows(
                    &view.output,
                    view.state.as_ref(),
                    None,
                    combined.with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
                )
                .await?,
            );
        }

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_window.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_window.cursors)
            .await?;
        Ok(Some(epoch))
    }

    /// Refresh a lookup join view: recompute the affected left rows (changed
    /// left rows plus the left rows whose join key changed on the right) and
    /// rewrite them with the current right payload.
    pub async fn refresh_lookup_join(
        &self,
        view: &LookupJoinView,
    ) -> Result<Option<i64>> {
        self.register_lookup_join_view(view).await?;
        validate_lookup_join_view(view)?;

        let left_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.left,
                view.left_filter.as_deref(),
            )
            .await?;
        let right_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.right,
                view.right_filter.as_deref(),
            )
            .await?;
        if left_window.added_files.is_empty() && right_window.added_files.is_empty() {
            return Ok(None);
        }
        let identity = left_window
            .identity
            .iter()
            .chain(right_window.identity.iter())
            .cloned()
            .collect::<Vec<_>>();
        let record = match self
            .begin_window(&view.view_id, &identity, &view.output)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, left_window.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_window.cursors)
                    .await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        commit_ids.extend(
            self.ensure_join_state(&view.output, view.state.as_ref())
                .await?,
        );
        let probe = lookup_join_probe(view);
        let has_left_exprs = view.key_exprs.left.iter().any(|expr| !expr.is_empty());
        let left_state_source =
            view.left.projected_state_source(&join_side_state_columns(
                &view.left,
                &view.join_keys,
                &view.key_exprs.left,
                &view.left_value,
                &view.output_columns,
                JoinSide::Left,
                view.left_filter.as_deref(),
            )?)?;
        let left_natural = super::join_state::natural_join_state_eligible(
            &left_state_source,
            &view.join_keys,
            &view.key_exprs.left,
        );
        let left_state = if has_left_exprs {
            // A computed key is not a source column, so the source cannot be
            // the keyed state even when the primary key names match.
            self.ensure_join_side_state_forced(
                &view.view_id,
                &left_state_source,
                &view.join_keys,
                StateRole::JoinLeft,
            )
            .await?
        } else if left_natural {
            self.ensure_join_side_state_natural(
                &view.view_id,
                &left_state_source,
                &view.join_keys,
                StateRole::JoinLeft,
                false,
            )
            .await?
        } else {
            self.ensure_join_side_state(
                &view.view_id,
                &left_state_source,
                &view.join_keys,
                StateRole::JoinLeft,
            )
            .await?
        };
        let left_state_empty = match &left_state {
            Some(state) => !state.has_current_files(&self.client).await?,
            None => false,
        };
        if left_state_empty {
            let state = left_state.as_ref().expect("empty side state");
            commit_ids.extend(
                self.sync_join_side_state(
                    &left_state_source,
                    state,
                    &view.join_keys,
                    &view.key_exprs.left,
                )
                .await?,
            );
        }
        self.checkpoint_epoch_states(&record).await?;
        let context = refresh_session();
        let left_changed = !left_window.added_files.is_empty();
        let right_changed = !right_window.added_files.is_empty();
        // A projected side state returns only its payload columns; keep the
        // delta in the same shape so the two frames can be unioned.  Without
        // a side state the source itself is the state and the full schema is
        // the common shape.
        let left_frame_columns = match &left_state {
            Some(state) => state
                .schema
                .fields()
                .iter()
                .filter(|field| field.name() != super::join_state::IVM_JOIN_KEY_COLUMN)
                .map(|field| field.name().clone())
                .collect::<Vec<_>>(),
            None => view
                .left
                .schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>(),
        };
        // The window deltas are the merged current state of the changed keys
        // and are read once: they seed the affected keys and, when the other
        // side did not change, replace that side's source read entirely.
        let delta_left = if left_changed {
            let delta = self.groups_table_frame(
                &context,
                &view.left,
                left_window.added_files.clone(),
            )?;
            Some(project_frame(delta, &left_frame_columns)?)
        } else {
            None
        };
        let delta_right = if right_changed {
            Some(self.groups_table_frame(
                &context,
                &view.right,
                right_window.added_files.clone(),
            )?)
        } else {
            None
        };

        let key_names = view
            .left
            .primary_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let key_exprs = view
            .left
            .primary_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let join_key_names = view
            .join_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();

        // The changed right key values, under the left key names: a computed
        // left key is materialized by the probe below, so the probe joins by
        // name.  Delete tombstones are kept: a right row that moved leaves
        // left rows at its old key to retract.
        let changed_keys = match &delta_right {
            Some(delta_right) => {
                let delta_schema = delta_right.schema().clone();
                Some(
                    delta_right
                        .clone()
                        .select(
                            view.join_keys
                                .iter()
                                .enumerate()
                                .map(|(index, key)| {
                                    let expr = match view
                                        .key_exprs
                                        .right
                                        .get(index)
                                        .filter(|expr| !expr.is_empty())
                                    {
                                        Some(rendered) => {
                                            context.state().create_logical_expr(
                                                rendered,
                                                &delta_schema,
                                            )?
                                        }
                                        None => {
                                            col(view.right_join_keys()[index].as_str())
                                        }
                                    };
                                    Ok(expr.alias(key.as_str()))
                                })
                                .collect::<Result<Vec<_>>>()?,
                        )?
                        .distinct()?,
                )
            }
            None => None,
        };
        // A right row can move to another join key without a delete tombstone
        // only when the join key is not the primary key.  When they are the
        // same columns, the delta's delete/insert pair already carries both
        // keys, so the 1.4M-key before-image probe would be pure overhead.
        let right_join_keys_are_primary =
            view.key_exprs.right.iter().all(|expr| expr.is_empty())
                && join_keys_are_primary_key(&view.join_keys, &view.right.primary_keys);
        let changed_keys = match (changed_keys, &delta_right) {
            (Some(current), Some(delta_right)) if !right_join_keys_are_primary => {
                let before = self
                    .join_keys_including_before(
                        &context,
                        &view.right,
                        &right_window,
                        delta_right,
                        view.right_join_keys(),
                        &view.key_exprs.right,
                        &view.join_keys,
                    )
                    .await?;
                Some(current.union(before)?.distinct()?)
            }
            (changed, _) => changed,
        };

        // A computed right key must be a plain source column for the source
        // itself to serve as the keyed state.
        let right_source_keyed = view.key_exprs.right.iter().all(|expr| {
            expr.is_empty() || view.right.schema.field_with_name(expr).is_ok()
        });
        // The source itself is the keyed state when its primary keys are the
        // join keys, in any column order, and no key is computed.
        let left_is_source_state = !has_left_exprs
            && !super::join_state::join_side_needs_state(&view.left, &view.join_keys);
        let left_keyed = left_state.is_some() || left_is_source_state;
        // A left-only change is just the delta.  Otherwise the affected left
        // rows are the delta rows plus the current left rows carrying a
        // changed right join key, read through the left side state.
        let left_now = if !right_changed {
            delta_left
                .clone()
                .ok_or_else(|| report!("lookup refresh without a left change"))?
        } else if left_keyed {
            let changed_keys = changed_keys
                .clone()
                .ok_or_else(|| report!("lookup refresh without changed keys"))?;
            let from_right = self
                .lookup_left_rows_for_keys(
                    &context,
                    &probe,
                    left_state.as_ref(),
                    changed_keys,
                    true,
                )
                .await?;
            // The probe reads the pre-window side state.  Drop the rows of
            // keys the left delta already carries, otherwise the stale row
            // and its new version both land in the output and merge-on-read
            // may keep the stale one.
            let from_right = match &delta_left {
                Some(delta_left) => {
                    let delta_pks =
                        delta_left.clone().select(key_exprs.clone())?.distinct()?;
                    from_right.join(
                        delta_pks,
                        JoinType::LeftAnti,
                        &key_names,
                        &key_names,
                        None,
                    )?
                }
                None => from_right,
            };
            match &delta_left {
                Some(delta_left) => delta_left.clone().union(from_right)?.distinct()?,
                None => from_right,
            }
        } else {
            self.current_table_frame(&context, &view.left)?
        };
        let mut left_now = filter_deletes(left_now, change_column(&view.left))?;
        if let Some(filter) = view.left_filter.as_deref() {
            left_now =
                left_now.filter(parse_filter(&context, &view.left.schema, filter)?)?;
        }
        // Update the side state after the right-change probe so that probe
        // reads the stable pre-window state; the left delta already covers
        // every left row this window changed.
        if !left_state_empty && let Some(state) = &left_state {
            commit_ids.extend(
                self.apply_join_side_delta(
                    &left_state_source,
                    state,
                    &left_window,
                    &view.join_keys,
                    &view.key_exprs.left,
                )
                .await?,
            );
        }

        // Symmetrically, a right-only change is the right delta; a left
        // change needs the current right rows to re-evaluate its projections.
        let right_now = if !left_changed {
            delta_right
                .clone()
                .ok_or_else(|| report!("lookup refresh without a right change"))?
        } else if right_source_keyed {
            // The right source is keyed by the lookup keys, so read exactly
            // the rows the affected left rows reference instead of scanning
            // the full right state.  Unmatched left keys still produce a null
            // right side for the LEFT JOIN.
            let probe = with_computed_keys(
                &context,
                left_now.clone(),
                &view.key_exprs.left,
                &view.join_keys,
            )?;
            let keys = view
                .join_keys
                .iter()
                .map(|key| col(key.as_str()))
                .collect::<Vec<_>>();
            let contribution = probe.select(keys)?.distinct()?;
            let right_keys = view.lookup_right_key_names();
            match &delta_right {
                Some(delta) => {
                    // The right delta already carries the current row for
                    // every right key this window changed.  Probe the source
                    // only for the remaining left keys; with a 100k-item
                    // window the delta usually covers most of them.
                    // The right delta comes from the source schema.  A
                    // computed right key is only materialized in the join
                    // state, so add it before the semi join below looks it up
                    // by `right_join_keys()`.
                    let delta_columns = delta
                        .schema()
                        .fields()
                        .iter()
                        .map(|field| field.name().clone())
                        .collect::<Vec<_>>();
                    let delta_with_keys = with_computed_keys(
                        &context,
                        delta.clone(),
                        &view.key_exprs.right,
                        view.right_join_keys(),
                    )?;
                    let delta_key_exprs = view
                        .join_keys
                        .iter()
                        .enumerate()
                        .map(|(index, key)| {
                            let expr = match view
                                .key_exprs
                                .right
                                .get(index)
                                .filter(|expr| !expr.is_empty())
                            {
                                Some(rendered) => context
                                    .state()
                                    .create_logical_expr(rendered, delta.schema())?,
                                None => col(view.right_join_keys()[index].as_str()),
                            };
                            Ok(expr.alias(key.as_str()))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let delta_keys = delta_with_keys
                        .clone()
                        .select(delta_key_exprs)?
                        .distinct()?;
                    let missing = contribution.clone().join(
                        delta_keys,
                        JoinType::LeftAnti,
                        &view
                            .join_keys
                            .iter()
                            .map(String::as_str)
                            .collect::<Vec<_>>(),
                        &view
                            .join_keys
                            .iter()
                            .map(String::as_str)
                            .collect::<Vec<_>>(),
                        None,
                    )?;
                    let from_delta =
                        filter_deletes(delta_with_keys, change_column(&view.right))?
                            .join(
                                contribution,
                                JoinType::LeftSemi,
                                &view
                                    .right_join_keys()
                                    .iter()
                                    .map(String::as_str)
                                    .collect::<Vec<_>>(),
                                &view
                                    .join_keys
                                    .iter()
                                    .map(String::as_str)
                                    .collect::<Vec<_>>(),
                                None,
                            )?;
                    let from_delta = project_frame(from_delta, &delta_columns)?;
                    let from_source = self
                        .lookup_source_by_positional_join_keys(
                            &context,
                            &view.right,
                            missing,
                            &view.join_keys,
                            &right_keys,
                            false,
                            false,
                        )
                        .await?;
                    from_delta.union(from_source)?
                }
                None => {
                    self.lookup_source_by_positional_join_keys(
                        &context,
                        &view.right,
                        contribution,
                        &view.join_keys,
                        &right_keys,
                        false,
                        false,
                    )
                    .await?
                }
            }
        } else {
            self.current_table_frame(&context, &view.right)?
        };
        let right_now = apply_side_filter(
            &context,
            filter_deletes(right_now, change_column(&view.right))?,
            &view.right.schema,
            view.right_filter.as_deref(),
        )?;

        // The changed left rows plus the left rows referencing a changed
        // right row.
        let mut affected = left_now
            .clone()
            .select(key_exprs.clone())?
            .limit(0, Some(0))?;
        if let Some(delta_left) = &delta_left {
            affected = delta_left
                .clone()
                .select(key_exprs.clone())?
                .distinct()?
                .union(affected)?;
        }
        if let Some(changed_keys) = &changed_keys {
            // The computed key is materialized under its join name.
            let probe = with_computed_keys(
                &context,
                left_now.clone(),
                &view.key_exprs.left,
                &view.join_keys,
            )?;
            affected = affected.union(
                probe
                    .join(
                        changed_keys.clone(),
                        JoinType::LeftSemi,
                        &join_key_names,
                        &join_key_names,
                        None,
                    )?
                    .select(key_exprs.clone())?,
            )?;
        }
        let affected = affected.distinct()?;

        // Read the output state.  A right-only window can probe the output by
        // its left primary key when that is the output identity; otherwise the
        // semi-joins below select the affected rows from the streaming state.
        let state_table = view.state.as_ref().unwrap_or(&view.output);
        let mv = if state_table.primary_keys == view.left.primary_keys
            && view.key_exprs.left.iter().all(|expr| expr.is_empty())
        {
            self.lookup_source_by_join_keys_null_safe(
                &context,
                state_table,
                affected.clone(),
                &view.left.primary_keys,
                &state_table.primary_keys,
                true,
            )
            .await?
        } else {
            self.current_table_frame(&context, state_table)?
        };

        // Rows written by this epoch make a replay a no-op.
        let already = mv
            .clone()
            .filter(col(IVM_EPOCH_COLUMN).eq(lit(epoch)))?
            .select(key_exprs.clone())?
            .distinct()?;
        let key_names_owned = key_names
            .iter()
            .map(|key| key.to_string())
            .collect::<Vec<_>>();
        let inserts = null_safe_identity_join(
            &context,
            lookup_join_projection(left_now, right_now, view)?,
            affected.clone(),
            &key_names_owned,
            JoinType::LeftSemi,
        )?;
        let inserts = null_safe_identity_join(
            &context,
            inserts,
            already,
            &key_names_owned,
            JoinType::LeftAnti,
        )?
        .select(lookup_join_output_columns(view))?
        .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let deletes = null_safe_identity_join(
            &context,
            mv,
            affected,
            &key_names_owned,
            JoinType::LeftSemi,
        )?
        .filter(col(IVM_EPOCH_COLUMN).not_eq(lit(epoch)))?
        .select(lookup_join_output_columns(view))?
        .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;

        let mut sort_exprs = key_exprs;
        sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
        commit_ids.extend(
            self.append_join_rows(
                &view.output,
                view.state.as_ref(),
                None,
                collapse_update_deletes(
                    &self.metadata,
                    &context,
                    &view.output,
                    inserts,
                    deletes,
                )
                .await?
                .sort_by(sort_exprs)?,
            )
            .await?,
        );
        self.checkpoint_epoch_states(&record).await?;

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_window.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_window.cursors)
            .await?;
        Ok(Some(epoch))
    }

    /// Persist a multi-right lookup join spec (idempotent).
    pub async fn register_multi_lookup_join_view(
        &self,
        view: &MultiLookupJoinView,
    ) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    fn multi_lookup_probe<'a>(
        &self,
        view: &'a MultiLookupJoinView,
        left: &'a IvmTable,
        right: &'a IvmTable,
        filter: Option<String>,
    ) -> LookupJoinView {
        LookupJoinView {
            view_id: view.view_id.clone(),
            left: left.clone(),
            right: right.clone(),
            output: view.mv.clone(),
            join_keys: view.join_keys.clone(),
            right_keys: Vec::new(),
            key_exprs: JoinKeyExprs::default(),
            left_filter: None,
            right_filter: filter,
            left_value: String::new(),
            right_value: String::new(),
            output_columns: Vec::new(),
            state: None,
        }
    }

    /// Refresh a multi-right lookup join: the left delta plus, for every
    /// changed right, the left rows found through the shared join-key index.
    pub async fn refresh_multi_lookup_join(
        &self,
        view: &MultiLookupJoinView,
    ) -> Result<Option<i64>> {
        self.register_multi_lookup_join_view(view).await?;
        validate_multi_lookup_join_view(view)?;

        let left_window = self
            .collect_source_window(&view.view_id, &view.left)
            .await?;
        let mut right_windows = Vec::with_capacity(view.rights.len());
        for (right, filter) in &view.rights {
            right_windows.push(
                self.collect_source_window_for_filter(
                    &view.view_id,
                    right,
                    filter.as_deref(),
                )
                .await?,
            );
        }
        if left_window.added_files.is_empty()
            && right_windows
                .iter()
                .all(|window| window.added_files.is_empty())
        {
            return Ok(None);
        }
        let mut identity = left_window.identity.clone();
        for window in &right_windows {
            identity.extend(window.identity.iter().cloned());
        }
        let record = match self
            .begin_window(&view.view_id, &identity, &view.mv)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, left_window.cursors)
                    .await?;
                for window in right_windows {
                    self.advance_cursors(&view.view_id, window.cursors).await?;
                }
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        // The fused view only needs the left primary key for a right-change
        // fanout; the full left row is read by PK when the affected output is
        // rewritten.  Keep the state narrow.
        let state_source = view
            .left
            .projected_state_source(&view.join_keys)
            .map_err(|error| report!("multi lookup state projection: {error}"))?;
        let natural_state = super::join_state::natural_join_state_eligible(
            &state_source,
            &view.join_keys,
            &[],
        );
        let left_state = if natural_state {
            self.ensure_join_side_state_natural(
                &view.view_id,
                &state_source,
                &view.join_keys,
                StateRole::JoinLeft,
                false,
            )
            .await?
        } else {
            self.ensure_join_side_state(
                &view.view_id,
                &state_source,
                &view.join_keys,
                StateRole::JoinLeft,
            )
            .await?
        };
        let left_state_empty = match &left_state {
            Some(state) => !state.has_current_files(&self.client).await?,
            None => false,
        };
        if left_state_empty {
            let state = left_state.as_ref().expect("empty side state");
            commit_ids.extend(
                self.sync_join_side_state(
                    &state_source,
                    state,
                    &view.join_keys,
                    &JoinKeyExprs::default().left,
                )
                .await?,
            );
        }
        self.checkpoint_epoch_states(&record).await?;

        let context = refresh_session();
        let left_changed = !left_window.added_files.is_empty();
        let left_pks = view.left.primary_keys.clone();
        let pk_exprs = left_pks
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        // A left change is taken from the window delta itself.  Re-reading the
        // source by primary key would still see an older insert when the same
        // window also has a delete marker for that key.
        let left_delta = if left_changed {
            Some(self.groups_table_frame(
                &context,
                &view.left,
                left_window.added_files.clone(),
            )?)
        } else {
            None
        };
        let mut affected = match &left_delta {
            Some(delta) => delta.clone().select(pk_exprs.clone())?.distinct()?,
            None => {
                let schema = project_schema(&view.left.schema, &left_pks)?;
                dataframe(&context, Vec::new(), &schema)?
            }
        };
        // Union the changed keys of every right before probing the left side
        // state.  The left rows are independent of which right changed them,
        // so one probe replaces one per right.
        let mut changed_keys: Option<DataFrame> = None;
        for (index, right) in view.rights.iter().enumerate() {
            if right_windows[index].added_files.is_empty() {
                continue;
            }
            let delta = self.groups_table_frame(
                &context,
                &right.0,
                right_windows[index].added_files.clone(),
            )?;
            // The right primary key is the join key, so every affected key is
            // present in the delta itself: an update keeps its key, and a key
            // change arrives as a delete of the old key plus an insert of the
            // new one.  No before-image lookup is needed.
            let keys = delta
                .select(
                    view.join_keys
                        .iter()
                        .map(|key| col(key.as_str()))
                        .collect::<Vec<_>>(),
                )?
                .distinct()?;
            changed_keys = Some(match changed_keys {
                Some(current) => current.union(keys)?.distinct()?,
                None => keys,
            });
        }
        let mut right_affected_keys: Option<DataFrame> = None;
        if let Some(changed_keys) = changed_keys {
            let from_right = if left_state.is_some() {
                let (right, filter) = view
                    .rights
                    .first()
                    .expect("multi lookup join has at least one right");
                let probe_view =
                    self.multi_lookup_probe(view, &state_source, right, filter.clone());
                let probe = lookup_join_probe(&probe_view);
                self.lookup_left_rows_for_keys(
                    &context,
                    &probe,
                    left_state.as_ref(),
                    changed_keys,
                    true,
                )
                .await?
            } else {
                // The left primary key is the join key, so its lookup uses
                // the join-key names in the contribution order.
                self.lookup_source_by_join_keys(
                    &context,
                    &view.left,
                    changed_keys,
                    &view.join_keys,
                    &view.join_keys,
                    true,
                )
                .await?
            };
            let from_right = from_right.select(pk_exprs.clone())?.distinct()?;
            affected = affected.union(from_right.clone())?.distinct()?;
            right_affected_keys = Some(from_right);
        }
        let affected = affected.distinct()?;
        // The state is a narrow join-key -> left-PK index.  Re-read the full
        // left rows from the source only for keys that did not change in this
        // window; the delta already carries the current version of the rest,
        // including deletes.
        let right_only_keys = match (right_affected_keys, &left_delta) {
            (Some(keys), Some(delta)) => Some(null_safe_identity_join(
                &context,
                keys,
                delta.clone().select(pk_exprs.clone())?.distinct()?,
                &left_pks,
                JoinType::LeftAnti,
            )?),
            (Some(keys), None) => Some(keys),
            (None, _) => None,
        };
        let left_from_right = match right_only_keys {
            Some(keys) => Some(
                self.lookup_source_by_join_keys_null_safe(
                    &context, &view.left, keys, &left_pks, &left_pks, true,
                )
                .await?,
            ),
            None => None,
        };
        let left_now = match (left_delta, left_from_right) {
            (Some(delta), Some(rows)) => delta.union(rows)?.distinct()?,
            (Some(delta), None) => delta,
            (None, Some(rows)) => rows,
            (None, None) => dataframe(&context, Vec::new(), &view.left.schema)?,
        };
        let left_now = filter_deletes(left_now, change_column(&view.left))?;
        // Update the side state after the right-change probe.  The probe then
        // reads the stable pre-window state, and the left delta already covers
        // every left row this window changed; appending first would make the
        // probe merge the just-written delete/insert rows for every bucket.
        if !left_state_empty && let Some(state) = &left_state {
            commit_ids.extend(
                self.apply_join_side_delta(
                    &state_source,
                    state,
                    &left_window,
                    &view.join_keys,
                    &JoinKeyExprs::default().left,
                )
                .await?,
            );
        }
        let mut right_nows = Vec::with_capacity(view.rights.len());
        for (right, filter) in &view.rights {
            let contribution = left_now
                .clone()
                .select(
                    view.join_keys
                        .iter()
                        .map(|key| col(key.as_str()))
                        .collect::<Vec<_>>(),
                )?
                .distinct()?;
            let now = self
                .lookup_source_by_join_keys(
                    &context,
                    right,
                    contribution,
                    &view.join_keys,
                    &view.join_keys,
                    false,
                )
                .await?;
            right_nows.push(apply_side_filter(
                &context,
                filter_deletes(now, change_column(right))?,
                &right.schema,
                filter.as_deref(),
            )?);
        }
        let joined = join_multi_lookup_frames(left_now, right_nows, view)?;

        let mv = self
            .lookup_source_by_join_keys_null_safe(
                &context,
                &view.mv,
                affected.clone(),
                &left_pks,
                &view.mv.primary_keys,
                true,
            )
            .await?;
        let already = mv
            .clone()
            .filter(col(IVM_EPOCH_COLUMN).eq(lit(epoch)))?
            .select(pk_exprs.clone())?
            .distinct()?;
        let inserts = null_safe_identity_join(
            &context,
            joined,
            affected.clone(),
            &left_pks,
            JoinType::LeftSemi,
        )?;
        let inserts = null_safe_identity_join(
            &context,
            inserts,
            already,
            &left_pks,
            JoinType::LeftAnti,
        )?
        .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let deletes = null_safe_identity_join(
            &context,
            mv,
            affected,
            &left_pks,
            JoinType::LeftSemi,
        )?
        .filter(col(IVM_EPOCH_COLUMN).not_eq(lit(epoch)))?
        .select(
            view.output_columns
                .iter()
                .map(|column| col(column.name.as_str()))
                .collect::<Vec<_>>(),
        )?
        .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;

        let mut sort_exprs = pk_exprs;
        sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
        commit_ids.extend(
            self.append_join_rows(
                &view.mv,
                None,
                None,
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
            .await?,
        );
        self.checkpoint_epoch_states(&record).await?;
        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_window.cursors)
            .await?;
        for window in right_windows {
            self.advance_cursors(&view.view_id, window.cursors).await?;
        }
        Ok(Some(epoch))
    }

    /// Rebuild a multi-right lookup join from the full source states.
    pub async fn rebuild_multi_lookup_join(
        &self,
        view: &MultiLookupJoinView,
    ) -> Result<i64> {
        self.register_multi_lookup_join_view(view).await?;
        validate_multi_lookup_join_view(view)?;
        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.mv.truncate(&self.client).await?;

        let left_baseline = self.source_baseline(&view.left).await?;
        let mut to_versions = left_baseline.to_versions;
        let mut cursors = left_baseline.cursors;
        let mut right_groups = Vec::with_capacity(view.rights.len());
        for (right, filter) in &view.rights {
            let baseline = self
                .source_baseline_for_filter(right, filter.as_deref())
                .await?;
            to_versions.extend(baseline.to_versions);
            cursors.extend(baseline.cursors);
            right_groups.push((right.clone(), baseline.groups, filter.clone()));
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

        let state_source = view
            .left
            .projected_state_source(&view.join_keys)
            .map_err(|error| report!("multi lookup state projection: {error}"))?;
        let natural_state = super::join_state::natural_join_state_eligible(
            &state_source,
            &view.join_keys,
            &[],
        );
        let left_state = if natural_state {
            self.ensure_join_side_state_natural(
                &view.view_id,
                &state_source,
                &view.join_keys,
                StateRole::JoinLeft,
                false,
            )
            .await?
        } else {
            self.ensure_join_side_state(
                &view.view_id,
                &state_source,
                &view.join_keys,
                StateRole::JoinLeft,
            )
            .await?
        };
        if let Some(state) = left_state {
            commit_ids.extend(
                self.sync_join_side_state(
                    &state_source,
                    &state,
                    &view.join_keys,
                    &JoinKeyExprs::default().left,
                )
                .await?,
            );
        }

        let context = refresh_session();
        let left_now = filter_deletes(
            self.groups_table_frame(&context, &view.left, left_baseline.groups)?,
            change_column(&view.left),
        )?;
        let mut right_nows = Vec::with_capacity(right_groups.len());
        for (right, groups, filter) in right_groups {
            let now = filter_deletes(
                self.groups_table_frame(&context, &right, groups)?,
                change_column(&right),
            )?;
            right_nows.push(apply_side_filter(
                &context,
                now,
                &right.schema,
                filter.as_deref(),
            )?);
        }
        let joined = join_multi_lookup_frames(left_now, right_nows, view)?;
        let frame = joined
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        commit_ids.extend(
            append_dataframe(&view.mv, &self.client, frame)
                .await?
                .commit_ids,
        );
        self.checkpoint_epoch_states(&record).await?;
        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, cursors).await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }

    /// Rebuild a lookup join view from the full source state.
    pub async fn rebuild_lookup_join(&self, view: &LookupJoinView) -> Result<i64> {
        self.register_lookup_join_view(view).await?;
        validate_lookup_join_view(view)?;

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.output.truncate(&self.client).await?;

        let left_baseline = self
            .source_baseline_for_filter(&view.left, view.left_filter.as_deref())
            .await?;
        let right_baseline = self
            .source_baseline_for_filter(&view.right, view.right_filter.as_deref())
            .await?;
        let mv_versions_before =
            output_partition_versions(&self.client, &view.output).await?;
        let mut to_versions = left_baseline.to_versions;
        to_versions.extend(right_baseline.to_versions);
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
                self.advance_cursors(&view.view_id, left_baseline.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_baseline.cursors)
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
        let has_left_exprs = view.key_exprs.left.iter().any(|expr| !expr.is_empty());
        let left_state_source =
            view.left.projected_state_source(&join_side_state_columns(
                &view.left,
                &view.join_keys,
                &view.key_exprs.left,
                &view.left_value,
                &view.output_columns,
                JoinSide::Left,
                view.left_filter.as_deref(),
            )?)?;
        let left_natural = super::join_state::natural_join_state_eligible(
            &left_state_source,
            &view.join_keys,
            &view.key_exprs.left,
        );
        let left_state = if has_left_exprs {
            self.ensure_join_side_state_forced(
                &view.view_id,
                &left_state_source,
                &view.join_keys,
                StateRole::JoinLeft,
            )
            .await?
        } else if left_natural {
            self.ensure_join_side_state_natural(
                &view.view_id,
                &left_state_source,
                &view.join_keys,
                StateRole::JoinLeft,
                false,
            )
            .await?
        } else {
            self.ensure_join_side_state(
                &view.view_id,
                &left_state_source,
                &view.join_keys,
                StateRole::JoinLeft,
            )
            .await?
        };
        if let Some(state) = left_state {
            commit_ids.extend(
                self.sync_join_side_state(
                    &left_state_source,
                    &state,
                    &view.join_keys,
                    &view.key_exprs.left,
                )
                .await?,
            );
        }

        let context = refresh_session();
        let mut left_now = filter_deletes(
            self.groups_table_frame(&context, &view.left, left_baseline.groups.clone())?,
            change_column(&view.left),
        )?;
        if let Some(filter) = view.left_filter.as_deref() {
            left_now =
                left_now.filter(parse_filter(&context, &view.left.schema, filter)?)?;
        }
        let right_now = apply_side_filter(
            &context,
            filter_deletes(
                self.groups_table_frame(
                    &context,
                    &view.right,
                    right_baseline.groups.clone(),
                )?,
                change_column(&view.right),
            )?,
            &view.right.schema,
            view.right_filter.as_deref(),
        )?;
        commit_ids.extend(
            append_dataframe(
                &view.output,
                &self.client,
                lookup_join_projection(left_now, right_now, view)?
                    .select(lookup_join_output_columns(view))?
                    .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                    .with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
            )
            .await?
            .commit_ids,
        );

        if let Some(state) = &view.state {
            commit_ids.extend(self.sync_join_state(&view.output, state).await?);
        }
        self.checkpoint_epoch_states(&record).await?;

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_baseline.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_baseline.cursors)
            .await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }

    /// Persist a lookup join view spec (idempotent).
    pub async fn register_lookup_join_view(&self, view: &LookupJoinView) -> Result<()> {
        let mut tables = vec![(StateRole::Mv, &view.output)];
        if let Some(state) = &view.state {
            tables.push((StateRole::State, state));
        }
        self.register_state_tables(&view.view_id, &tables).await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a left join view: rewrite every pair of the affected left rows
    /// (the changed left rows plus the left rows that reference a changed
    /// right row).
    pub async fn refresh_left_join(&self, view: &LeftJoinView) -> Result<Option<i64>> {
        self.register_left_join_view(view).await?;
        validate_left_join_view(view)?;

        let left_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.left,
                view.left_filter.as_deref(),
            )
            .await?;
        let right_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.right,
                view.right_filter.as_deref(),
            )
            .await?;
        if left_window.added_files.is_empty() && right_window.added_files.is_empty() {
            return Ok(None);
        }
        let identity = left_window
            .identity
            .iter()
            .chain(right_window.identity.iter())
            .cloned()
            .collect::<Vec<_>>();
        let record = match self
            .begin_window(&view.view_id, &identity, &view.output)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, left_window.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_window.cursors)
                    .await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        let probe = left_join_probe(view);
        let keyed =
            !view.left.primary_keys.is_empty() && !view.right.primary_keys.is_empty();
        let right_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        let left_state_source =
            view.left.projected_state_source(&join_side_state_columns(
                &view.left,
                &view.join_keys,
                &view.key_exprs.left,
                &view.left_value,
                &view.output_columns,
                JoinSide::Left,
                view.left_filter.as_deref(),
            )?)?;
        let right_state_source =
            view.right.projected_state_source(&join_side_state_columns(
                &view.right,
                right_keys,
                &view.key_exprs.right,
                &view.right_value,
                &view.output_columns,
                JoinSide::Right,
                view.right_filter.as_deref(),
            )?)?;
        let key_exprs_empty = view
            .key_exprs
            .left
            .iter()
            .chain(&view.key_exprs.right)
            .all(|expr| expr.is_empty());
        let left_access = super::join_state::join_side_access(
            &left_state_source,
            &view.join_keys,
            key_exprs_empty,
            view.null_safe,
        );
        let right_access = super::join_state::join_side_access(
            &right_state_source,
            right_keys,
            key_exprs_empty,
            view.null_safe,
        );
        let left_state = if keyed {
            self.ensure_join_side_state_for_access(
                &view.view_id,
                &left_state_source,
                &view.join_keys,
                StateRole::JoinLeft,
                left_access,
                false,
            )
            .await?
        } else {
            None
        };
        let right_state = if keyed {
            self.ensure_join_side_state_for_access(
                &view.view_id,
                &right_state_source,
                right_keys,
                StateRole::JoinRight,
                right_access,
                false,
            )
            .await?
        } else {
            None
        };
        if let Some(state) = &left_state {
            commit_ids.extend(if state.current_files(&self.client).await?.is_empty() {
                self.sync_join_side_state(
                    &left_state_source,
                    state,
                    &view.join_keys,
                    &view.key_exprs.left,
                )
                .await?
            } else {
                self.apply_join_side_delta(
                    &left_state_source,
                    state,
                    &left_window,
                    &view.join_keys,
                    &view.key_exprs.left,
                )
                .await?
            });
        }
        if let Some(state) = &right_state {
            commit_ids.extend(if state.current_files(&self.client).await?.is_empty() {
                self.sync_join_side_state(
                    &right_state_source,
                    state,
                    right_keys,
                    &view.key_exprs.right,
                )
                .await?
            } else {
                self.apply_join_side_delta(
                    &right_state_source,
                    state,
                    &right_window,
                    right_keys,
                    &view.key_exprs.right,
                )
                .await?
            });
        }
        self.checkpoint_epoch_states(&record).await?;

        let context = refresh_session();
        let delta_left = if !left_window.added_files.is_empty() {
            Some(self.groups_table_frame(
                &context,
                &view.left,
                left_window.added_files.clone(),
            )?)
        } else {
            None
        };
        let delta_right = if !right_window.added_files.is_empty() {
            Some(self.groups_table_frame(
                &context,
                &view.right,
                right_window.added_files.clone(),
            )?)
        } else {
            None
        };
        let one_sided = if keyed {
            self.keyed_one_sided_join_sides(
                &context,
                &probe,
                left_state.as_ref(),
                right_state.as_ref(),
                delta_left.as_ref(),
                delta_right.as_ref(),
                Some(&right_window),
            )
            .await?
        } else {
            None
        };
        let mv_empty = view.output.current_files(&self.client).await?.is_empty();
        let both_sided = if keyed && !mv_empty {
            match (&delta_left, &delta_right) {
                (Some(delta_left), Some(delta_right)) => Some(
                    self.keyed_both_sided_left_join_sides(
                        &context,
                        view,
                        left_state.as_ref(),
                        right_state.as_ref(),
                        &right_window,
                        delta_left,
                        delta_right,
                    )
                    .await?,
                ),
                _ => None,
            }
        } else {
            None
        };
        let keyed_affected = one_sided.is_some() || both_sided.is_some();
        let (left_now, right_now) = match (one_sided, both_sided) {
            (Some(sides), _) => sides,
            (None, Some(sides)) => sides,
            _ => (
                apply_side_filter(
                    &context,
                    filter_deletes(
                        self.current_table_frame(&context, &view.left)?,
                        change_column(&view.left),
                    )?,
                    &view.left.schema,
                    view.left_filter.as_deref(),
                )?,
                apply_side_filter(
                    &context,
                    filter_deletes(
                        self.current_table_frame(&context, &view.right)?,
                        change_column(&view.right),
                    )?,
                    &view.right.schema,
                    view.right_filter.as_deref(),
                )?,
            ),
        };

        let key_names = view
            .left
            .primary_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let key_exprs = view
            .left
            .primary_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let left_alias_names = view
            .left
            .primary_keys
            .iter()
            .map(|key| left_pk_alias(key))
            .collect::<Vec<_>>();
        let left_alias_refs = left_alias_names
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let join_key_names = view
            .join_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let right_join_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };

        // The pair join rewrites every pair of an affected row.  A changed
        // join key can invalidate the other side's old match, so the seed
        // starts from the current keys: conservative (the refresh is O(view
        // size), a recorded follow-up) but correct.
        let mut affected = left_now.clone().select(key_exprs.clone())?;
        if !left_window.added_files.is_empty() {
            let delta_left = self.groups_table_frame(
                &context,
                &view.left,
                left_window.added_files.clone(),
            )?;
            affected = delta_left
                .select(key_exprs.clone())?
                .distinct()?
                .union(affected)?;
        }
        if !right_window.added_files.is_empty() {
            let delta_right = self.groups_table_frame(
                &context,
                &view.right,
                right_window.added_files.clone(),
            )?;
            // The changed right key values, under the left key names: a
            // computed left key is materialized below, so the probe joins by
            // name.
            let delta_schema = delta_right.schema().clone();
            let changed_keys = delta_right
                .select(
                    view.join_keys
                        .iter()
                        .enumerate()
                        .map(|(index, key)| {
                            let expr = match view
                                .key_exprs
                                .right
                                .get(index)
                                .filter(|expr| !expr.is_empty())
                            {
                                Some(rendered) => context
                                    .state()
                                    .create_logical_expr(rendered, &delta_schema)?,
                                None => col(right_join_keys[index].as_str()),
                            };
                            Ok(expr.alias(key.as_str()))
                        })
                        .collect::<Result<Vec<_>>>()?,
                )?
                .distinct()?;
            // The computed key is materialized under its join name.
            let probe = with_computed_keys(
                &context,
                left_now.clone(),
                &view.key_exprs.left,
                &view.join_keys,
            )?;
            affected = affected.union(
                keyed_semi_join(
                    &context,
                    probe,
                    changed_keys,
                    &join_key_names,
                    &join_key_names,
                    view.null_safe,
                )?
                .select(key_exprs.clone())?,
            )?;
        }
        let affected = affected.distinct()?;

        // A keyed window's affected left identities address every output pair
        // directly (a LEFT join has no right-only row).  The fallback keeps
        // the partition-scoped or full MV read for non-keyed windows.
        let mv = if keyed_affected {
            self.lookup_output_side(
                &context,
                &view.output,
                &affected,
                &view.left.primary_keys,
                &left_alias_names,
            )
            .await?
        } else {
            match single_side_join_mv_partitions(
                &view.output,
                &view.left,
                &left_window,
                &view.right,
                &right_window,
            ) {
                Some(restriction) => {
                    self.current_table_frame_filtered_partitions(
                        &context,
                        &view.output,
                        Vec::new(),
                        &restriction,
                    )
                    .await?
                }
                None => self.current_table_frame(&context, &view.output)?,
            }
        };

        // Rewrite all pairs of the affected left rows; a replay deletes and
        // re-inserts the same pairs, so no epoch guard is needed.
        let left_rows = left_now.join(
            affected.clone(),
            JoinType::LeftSemi,
            &key_names,
            &key_names,
            None,
        )?;
        let inserts = keyed_join_projection(
            &context,
            left_rows,
            right_now,
            &view.parts(),
            JoinType::Left,
        )?
        .select(keyed_join_output_columns(
            &view.parts(),
            IdentitySource::EncodedSides,
        )?)?
        .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let deletes = mv
            .join(
                affected,
                JoinType::LeftSemi,
                &left_alias_refs,
                &key_names,
                None,
            )?
            .select(keyed_join_output_columns(
                &view.parts(),
                IdentitySource::Stored,
            )?)?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;

        let pair_keys = view
            .left
            .primary_keys
            .iter()
            .map(|key| left_pk_alias(key))
            .chain(
                view.right
                    .primary_keys
                    .iter()
                    .map(|key| right_pk_alias(key)),
            )
            .collect::<Vec<_>>();
        let mut sort_exprs = pair_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
        commit_ids.extend(
            append_dataframe(
                &view.output,
                &self.client,
                collapse_update_deletes(
                    &self.metadata,
                    &context,
                    &view.output,
                    inserts,
                    deletes,
                )
                .await?
                .sort_by(sort_exprs)?,
            )
            .await?
            .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_window.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_window.cursors)
            .await?;
        Ok(Some(epoch))
    }

    /// Rebuild a left join view from the full source state.
    pub async fn rebuild_left_join(&self, view: &LeftJoinView) -> Result<i64> {
        self.register_left_join_view(view).await?;
        validate_left_join_view(view)?;

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.output.truncate(&self.client).await?;

        let left_baseline = self
            .source_baseline_for_filter(&view.left, view.left_filter.as_deref())
            .await?;
        let right_baseline = self
            .source_baseline_for_filter(&view.right, view.right_filter.as_deref())
            .await?;
        let mv_versions_before =
            output_partition_versions(&self.client, &view.output).await?;
        let mut to_versions = left_baseline.to_versions;
        to_versions.extend(right_baseline.to_versions);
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
                self.advance_cursors(&view.view_id, left_baseline.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_baseline.cursors)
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
        let right_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        commit_ids.extend(
            self.sync_full_join_side_states(
                &view.view_id,
                &view.left,
                &view.right,
                &view.join_keys,
                right_keys,
                &view.key_exprs.left,
                &view.key_exprs.right,
                &join_side_state_columns(
                    &view.left,
                    &view.join_keys,
                    &view.key_exprs.left,
                    &view.left_value,
                    &view.output_columns,
                    JoinSide::Left,
                    view.left_filter.as_deref(),
                )?,
                &join_side_state_columns(
                    &view.right,
                    right_keys,
                    &view.key_exprs.right,
                    &view.right_value,
                    &view.output_columns,
                    JoinSide::Right,
                    view.right_filter.as_deref(),
                )?,
                view.null_safe,
            )
            .await?,
        );
        self.checkpoint_epoch_states(&record).await?;

        let context = refresh_session();
        let left_now = apply_side_filter(
            &context,
            filter_deletes(
                self.groups_table_frame(
                    &context,
                    &view.left,
                    left_baseline.groups.clone(),
                )?,
                change_column(&view.left),
            )?,
            &view.left.schema,
            view.left_filter.as_deref(),
        )?;
        let right_now = apply_side_filter(
            &context,
            filter_deletes(
                self.groups_table_frame(
                    &context,
                    &view.right,
                    right_baseline.groups.clone(),
                )?,
                change_column(&view.right),
            )?,
            &view.right.schema,
            view.right_filter.as_deref(),
        )?;
        let rows = keyed_join_projection(
            &context,
            left_now,
            right_now,
            &view.parts(),
            JoinType::Left,
        )?
        .select(keyed_join_output_columns(
            &view.parts(),
            IdentitySource::EncodedSides,
        )?)?
        .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        commit_ids.extend(
            append_dataframe(&view.output, &self.client, rows)
                .await?
                .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_baseline.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_baseline.cursors)
            .await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }

    /// Persist a left join view spec (idempotent).
    pub async fn register_left_join_view(&self, view: &LeftJoinView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.output)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a full join view: rewrite the pairs of the affected left rows
    /// and of the affected right rows (including their NULL-padded rows).
    pub async fn refresh_full_join(&self, view: &FullJoinView) -> Result<Option<i64>> {
        self.register_full_join_view(view).await?;
        validate_full_join_view(view)?;

        let left_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.left,
                view.left_filter.as_deref(),
            )
            .await?;
        let right_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.right,
                view.right_filter.as_deref(),
            )
            .await?;
        if left_window.added_files.is_empty() && right_window.added_files.is_empty() {
            return Ok(None);
        }
        let identity = left_window
            .identity
            .iter()
            .chain(right_window.identity.iter())
            .cloned()
            .collect::<Vec<_>>();
        let record = match self
            .begin_window(&view.view_id, &identity, &view.output)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, left_window.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_window.cursors)
                    .await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();

        let probe = full_join_probe(view);
        let keyed =
            !view.left.primary_keys.is_empty() && !view.right.primary_keys.is_empty();
        let right_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        let left_state_source =
            view.left.projected_state_source(&join_side_state_columns(
                &view.left,
                &view.join_keys,
                &view.key_exprs.left,
                &view.left_value,
                &view.output_columns,
                JoinSide::Left,
                view.left_filter.as_deref(),
            )?)?;
        let right_state_source =
            view.right.projected_state_source(&join_side_state_columns(
                &view.right,
                right_keys,
                &view.key_exprs.right,
                &view.right_value,
                &view.output_columns,
                JoinSide::Right,
                view.right_filter.as_deref(),
            )?)?;
        let key_exprs_empty = view
            .key_exprs
            .left
            .iter()
            .chain(&view.key_exprs.right)
            .all(|expr| expr.is_empty());
        let left_access = super::join_state::join_side_access(
            &left_state_source,
            &view.join_keys,
            key_exprs_empty,
            view.null_safe,
        );
        let right_access = super::join_state::join_side_access(
            &right_state_source,
            right_keys,
            key_exprs_empty,
            view.null_safe,
        );
        let left_state = if keyed {
            self.ensure_join_side_state_for_access(
                &view.view_id,
                &left_state_source,
                &view.join_keys,
                StateRole::JoinLeft,
                left_access,
                false,
            )
            .await?
        } else {
            None
        };
        let right_state = if keyed {
            self.ensure_join_side_state_for_access(
                &view.view_id,
                &right_state_source,
                right_keys,
                StateRole::JoinRight,
                right_access,
                false,
            )
            .await?
        } else {
            None
        };
        if let Some(state) = &left_state {
            commit_ids.extend(if state.current_files(&self.client).await?.is_empty() {
                self.sync_join_side_state(
                    &left_state_source,
                    state,
                    &view.join_keys,
                    &view.key_exprs.left,
                )
                .await?
            } else {
                self.apply_join_side_delta(
                    &left_state_source,
                    state,
                    &left_window,
                    &view.join_keys,
                    &view.key_exprs.left,
                )
                .await?
            });
        }
        if let Some(state) = &right_state {
            commit_ids.extend(if state.current_files(&self.client).await?.is_empty() {
                self.sync_join_side_state(
                    &right_state_source,
                    state,
                    right_keys,
                    &view.key_exprs.right,
                )
                .await?
            } else {
                self.apply_join_side_delta(
                    &right_state_source,
                    state,
                    &right_window,
                    right_keys,
                    &view.key_exprs.right,
                )
                .await?
            });
        }
        self.checkpoint_epoch_states(&record).await?;

        let context = refresh_session();
        let delta_left = if !left_window.added_files.is_empty() {
            Some(self.groups_table_frame(
                &context,
                &view.left,
                left_window.added_files.clone(),
            )?)
        } else {
            None
        };
        let delta_right = if !right_window.added_files.is_empty() {
            Some(self.groups_table_frame(
                &context,
                &view.right,
                right_window.added_files.clone(),
            )?)
        } else {
            None
        };
        let one_sided = if keyed {
            self.keyed_one_sided_join_sides(
                &context,
                &probe,
                left_state.as_ref(),
                right_state.as_ref(),
                delta_left.as_ref(),
                delta_right.as_ref(),
                Some(&right_window),
            )
            .await?
        } else {
            None
        };
        let one_sided_keyed = one_sided.is_some();
        let mv_empty = view.output.current_files(&self.client).await?.is_empty();
        let both_sided = if keyed && !mv_empty && !view.null_safe {
            match (&delta_left, &delta_right) {
                (Some(delta_left), Some(delta_right)) => Some(
                    self.keyed_both_sided_full_join_sides(
                        &context,
                        view,
                        left_state.as_ref(),
                        right_state.as_ref(),
                        &left_window,
                        &right_window,
                        delta_left,
                        delta_right,
                    )
                    .await?,
                ),
                _ => None,
            }
        } else {
            None
        };
        let both_sided_keyed = both_sided.is_some();
        let keyed_affected = one_sided_keyed || both_sided_keyed;
        let (left_now, right_now) = match (one_sided, both_sided) {
            (Some(sides), _) => sides,
            (None, Some(sides)) => sides,
            _ => (
                apply_side_filter(
                    &context,
                    filter_deletes(
                        self.current_table_frame(&context, &view.left)?,
                        change_column(&view.left),
                    )?,
                    &view.left.schema,
                    view.left_filter.as_deref(),
                )?,
                apply_side_filter(
                    &context,
                    filter_deletes(
                        self.current_table_frame(&context, &view.right)?,
                        change_column(&view.right),
                    )?,
                    &view.right.schema,
                    view.right_filter.as_deref(),
                )?,
            ),
        };

        let left_key_names = view
            .left
            .primary_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let left_key_exprs = view
            .left
            .primary_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let left_alias_names = view
            .left
            .primary_keys
            .iter()
            .map(|key| left_pk_alias(key))
            .collect::<Vec<_>>();
        let left_alias_refs = left_alias_names
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let right_key_names = view
            .right
            .primary_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let right_key_exprs = view
            .right
            .primary_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let right_alias_names = view
            .right
            .primary_keys
            .iter()
            .map(|key| right_pk_alias(key))
            .collect::<Vec<_>>();
        let right_alias_refs = right_alias_names
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let join_key_names = view
            .join_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        // The right source's key columns when they differ from the left ones.
        let right_join_names = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        let right_join_key_names = right_join_names
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        // The key columns under their own names: a computed key is selected
        // as its expression.
        let join_key_exprs = key_columns(
            &context,
            left_now.schema(),
            &view.key_exprs.left,
            &view.join_keys,
        )?;
        let right_join_key_exprs = key_columns(
            &context,
            right_now.schema(),
            &view.key_exprs.right,
            right_join_names,
        )?;

        let left_changed = delta_left.is_some();
        let right_changed = delta_right.is_some();
        // For a one-sided keyed window the affected identities are already
        // present in `left_now`/`right_now`; do not conservatively add the
        // opposite side's full key set.
        let mut affected_left = left_now.clone().select(left_key_exprs.clone())?;
        let mut affected_right =
            if both_sided_keyed || (one_sided_keyed && !right_changed) {
                right_now
                    .clone()
                    .select(right_key_exprs.clone())?
                    .limit(0, Some(0))?
            } else {
                right_now.clone().select(right_key_exprs.clone())?
            };
        let mut right_delta_rows = None;
        if left_changed {
            let delta_left = apply_side_filter(
                &context,
                self.groups_table_frame(
                    &context,
                    &view.left,
                    left_window.added_files.clone(),
                )?,
                &view.left.schema,
                view.left_filter.as_deref(),
            )?;
            affected_left = affected_left.union(
                delta_left
                    .clone()
                    .select(left_key_exprs.clone())?
                    .distinct()?,
            )?;
            if !keyed_affected {
                let changed_keys =
                    delta_left.select(join_key_exprs.clone())?.distinct()?;
                let probe = with_computed_keys(
                    &context,
                    right_now.clone(),
                    &view.key_exprs.right,
                    right_join_names,
                )?;
                affected_right = affected_right.union(
                    keyed_semi_join(
                        &context,
                        probe,
                        changed_keys,
                        &right_join_key_names,
                        &join_key_names,
                        view.null_safe,
                    )?
                    .select(right_key_exprs.clone())?,
                )?;
            }
        }
        if !right_window.added_files.is_empty() {
            let delta_right = apply_side_filter(
                &context,
                self.groups_table_frame(
                    &context,
                    &view.right,
                    right_window.added_files.clone(),
                )?,
                &view.right.schema,
                view.right_filter.as_deref(),
            )?;
            affected_right = affected_right.union(
                delta_right
                    .clone()
                    .select(right_key_exprs.clone())?
                    .distinct()?,
            )?;
            right_delta_rows = Some(apply_side_filter(
                &context,
                filter_deletes(delta_right.clone(), change_column(&view.right))?,
                &view.right.schema,
                view.right_filter.as_deref(),
            )?);
            if !keyed_affected {
                let changed_keys = delta_right
                    .select(right_join_key_exprs.clone())?
                    .distinct()?;
                let probe = with_computed_keys(
                    &context,
                    left_now.clone(),
                    &view.key_exprs.left,
                    &view.join_keys,
                )?;
                affected_left = affected_left.union(
                    keyed_semi_join(
                        &context,
                        probe,
                        changed_keys,
                        &join_key_names,
                        &right_join_key_names,
                        view.null_safe,
                    )?
                    .select(left_key_exprs.clone())?,
                )?;
            }
        }
        let affected_left = affected_left.distinct()?;
        let affected_right = affected_right.distinct()?;

        // For a one-sided keyed window the affected identities address the
        // stored pairs directly.  A right-only window may also create or
        // retract a NULL-padded right row, so both identity sides are probed.
        let mv = if both_sided_keyed || (one_sided_keyed && view.identity_column) {
            let left = self
                .lookup_output_side(
                    &context,
                    &view.output,
                    &affected_left,
                    &view.left.primary_keys,
                    &left_alias_names,
                )
                .await?;
            let right = self
                .lookup_output_side(
                    &context,
                    &view.output,
                    &affected_right,
                    &view.right.primary_keys,
                    &right_alias_names,
                )
                .await?;
            left.union(right)?.distinct()?
        } else {
            match single_side_join_mv_partitions(
                &view.output,
                &view.left,
                &left_window,
                &view.right,
                &right_window,
            ) {
                Some(restriction) => {
                    self.current_table_frame_filtered_partitions(
                        &context,
                        &view.output,
                        Vec::new(),
                        &restriction,
                    )
                    .await?
                }
                None => self.current_table_frame(&context, &view.output)?,
            }
        };

        // A both-sided FULL window also needs right-only rows for right
        // rows whose only left match disappeared.  Those rows are named by
        // the old MV pairs of the affected left rows.  Only an explicit
        // anti-join against the current left matches may emit them; matched
        // right rows stay in the left-pair stream.
        let both_sided_orphan = if both_sided_keyed {
            let right_ids = mv
                .clone()
                .select(
                    right_alias_names
                        .iter()
                        .map(|alias| col(alias.as_str()))
                        .collect::<Vec<_>>(),
                )?
                .filter(
                    right_alias_names
                        .iter()
                        .map(|alias| col(alias.as_str()).is_not_null())
                        .reduce(|left, right| left.and(right))
                        .ok_or_else(|| report!("full join has no right identity"))?,
                )?
                .distinct()?;
            let right_source_ids = right_ids.select(
                right_alias_names
                    .iter()
                    .zip(&view.right.primary_keys)
                    .map(|(alias, key)| col(alias.as_str()).alias(key.as_str()))
                    .collect::<Vec<_>>(),
            )?;
            let right_rows = self
                .lookup_source_by_join_keys_null_safe(
                    &context,
                    &view.right,
                    right_source_ids,
                    &view.right.primary_keys,
                    &view.right.primary_keys,
                    true,
                )
                .await?;
            let right_rows = apply_side_filter(
                &context,
                filter_deletes(right_rows, change_column(&view.right))?,
                &view.right.schema,
                view.right_filter.as_deref(),
            )?;
            let contribution = right_rows
                .clone()
                .select(
                    right_join_names
                        .iter()
                        .zip(&view.join_keys)
                        .map(|(right, key)| col(right.as_str()).alias(key.as_str()))
                        .collect::<Vec<_>>(),
                )?
                .distinct()?;
            let left_matches = self
                .lookup_source_by_join_keys(
                    &context,
                    &view.left,
                    contribution,
                    &view.join_keys,
                    &view.join_keys,
                    true,
                )
                .await?;
            let left_match_keys = left_matches
                .select(
                    view.join_keys
                        .iter()
                        .map(|key| col(key.as_str()))
                        .collect::<Vec<_>>(),
                )?
                .distinct()?;
            let unmatched = right_rows
                .join(
                    left_match_keys,
                    JoinType::LeftAnti,
                    &right_join_key_names,
                    &join_key_names,
                    None,
                )?
                .distinct()?;
            let empty_left = left_now.clone().limit(0, Some(0))?;
            Some(keyed_join_projection(
                &context,
                empty_left,
                unmatched,
                &view.parts(),
                JoinType::Right,
            )?)
        } else {
            None
        };

        // A left-only keyed window can remove a match for an unchanged right
        // row.  The old pairs (read above) identify those right identities;
        // re-read their current matches so the right row can be emitted with
        // a NULL left side when no left row references it any more.
        let mut affected_right_for_deletes = affected_right.clone();
        let right_recovery = if one_sided_keyed && left_changed && !right_changed {
            let right_ids = mv
                .clone()
                .select(
                    right_alias_names
                        .iter()
                        .map(|alias| col(alias.as_str()))
                        .collect::<Vec<_>>(),
                )?
                .filter(
                    right_alias_names
                        .iter()
                        .map(|alias| col(alias.as_str()).is_not_null())
                        .reduce(|left, right| left.and(right))
                        .ok_or_else(|| report!("full join has no right identity"))?,
                )?
                .distinct()?;
            let right_source_ids = right_ids.clone().select(
                right_alias_names
                    .iter()
                    .zip(&view.right.primary_keys)
                    .map(|(alias, key)| col(alias.as_str()).alias(key.as_str()))
                    .collect::<Vec<_>>(),
            )?;
            let right_rows = self
                .lookup_source_by_join_keys_null_safe(
                    &context,
                    &view.right,
                    right_source_ids.clone(),
                    &view.right.primary_keys,
                    &view.right.primary_keys,
                    true,
                )
                .await?;
            let right_rows = apply_side_filter(
                &context,
                right_rows,
                &view.right.schema,
                view.right_filter.as_deref(),
            )?;
            let right_for_keys = super::join_state::materialize_join_keys(
                &context,
                right_rows.clone(),
                &view.key_exprs.right,
                &view.join_keys,
            )?;
            // A plain right key may have a different name from the left key
            // (ON l.jk = r.rk).  The contribution is keyed by the left names,
            // so alias the plain columns; computed keys already carry them.
            let right_join_names = if view.right_keys.is_empty() {
                &view.join_keys
            } else {
                &view.right_keys
            };
            let contribution = right_for_keys
                .select(
                    view.join_keys
                        .iter()
                        .enumerate()
                        .map(|(index, key)| {
                            let computed = view
                                .key_exprs
                                .right
                                .get(index)
                                .is_some_and(|expr| !expr.is_empty());
                            if computed {
                                col(key.as_str())
                            } else {
                                col(right_join_names[index].as_str()).alias(key.as_str())
                            }
                        })
                        .collect::<Vec<_>>(),
                )?
                .distinct()?;
            let left_for_right = self
                .lookup_left_rows_for_keys(
                    &context,
                    &probe,
                    left_state.as_ref(),
                    contribution,
                    false,
                )
                .await?;
            let left_for_right = apply_side_filter(
                &context,
                left_for_right,
                &view.left.schema,
                view.left_filter.as_deref(),
            )?;
            affected_right_for_deletes =
                affected_right_for_deletes.union(right_source_ids)?;
            Some((left_for_right, right_rows))
        } else {
            None
        };

        // A right-only row becomes a matched pair when a new left row starts
        // referencing its key.  The old right-only row has a NULL left
        // identity, so it is not covered by the affected-left delete set;
        // read the right identities the affected left rows now match and
        // retract their NULL-left rows explicitly.
        let right_only_deletes = if both_sided_keyed {
            let matched_right = right_now
                .clone()
                .select(right_key_exprs.clone())?
                .distinct()?;
            let old = self
                .lookup_output_side(
                    &context,
                    &view.output,
                    &matched_right,
                    &view.right.primary_keys,
                    &right_alias_names,
                )
                .await?;
            let all_left_null = left_alias_names
                .iter()
                .map(|alias| col(alias.as_str()).is_null())
                .reduce(|left, right| left.and(right))
                .ok_or_else(|| report!("full join has no left identity"))?;
            Some(
                old.filter(all_left_null)?
                    .select(keyed_join_output_columns(
                        &view.parts(),
                        IdentitySource::Stored,
                    )?)?,
            )
        } else {
            None
        };

        // Rewrite all pairs of the affected rows on either side; identical
        // pairs are deduplicated.
        let left_rows = left_now.clone().join(
            affected_left.clone(),
            JoinType::LeftSemi,
            &left_key_names,
            &left_key_names,
            None,
        )?;
        let matching_right_rows = right_now.clone().join(
            affected_right.clone(),
            JoinType::LeftSemi,
            &right_key_names,
            &right_key_names,
            None,
        )?;
        let right_rows = if one_sided_keyed && right_changed {
            // A one-sided right window reads the left side state, and the
            // right state frame may be projected; the right delta must use the
            // same payload columns before the two streams can be unioned.
            let right_now_columns = right_now
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>();
            let delta_rows = project_frame(
                right_delta_rows
                    .ok_or_else(|| report!("right delta rows are missing"))?,
                &right_now_columns,
            )?
            .join(
                affected_right.clone(),
                JoinType::LeftSemi,
                &right_key_names,
                &right_key_names,
                None,
            )?;
            matching_right_rows.union(delta_rows)?.distinct()?
        } else {
            matching_right_rows
        };
        let left_pairs = keyed_join_projection(
            &context,
            left_rows,
            right_now.clone(),
            &view.parts(),
            JoinType::Left,
        )?;
        let right_pairs = if both_sided_keyed {
            let delta_rows = right_now.clone().join(
                affected_right.clone(),
                JoinType::LeftSemi,
                &right_key_names,
                &right_key_names,
                None,
            )?;
            let delta_pairs = keyed_join_projection(
                &context,
                left_now.clone(),
                delta_rows,
                &view.parts(),
                JoinType::Right,
            )?;
            Some(match both_sided_orphan {
                Some(orphan) => delta_pairs.union(orphan)?.distinct()?,
                None => delta_pairs,
            })
        } else if let Some((left_for_right, right_rows)) = right_recovery {
            Some(keyed_join_projection(
                &context,
                left_for_right,
                right_rows,
                &view.parts(),
                JoinType::Right,
            )?)
        } else if one_sided_keyed && !right_changed {
            None
        } else {
            Some(keyed_join_projection(
                &context,
                left_now,
                right_rows,
                &view.parts(),
                JoinType::Right,
            )?)
        };
        // The pair projection carries each side's encoded identity; compose
        // them here and drop the per-side columns on the way out.
        let composed = match right_pairs {
            Some(right_pairs) => left_pairs.union(right_pairs)?.distinct()?,
            None => left_pairs.distinct()?,
        };
        let inserts = composed.select(keyed_join_output_columns(
            &view.parts(),
            IdentitySource::EncodedSides,
        )?)?;
        let inserts = inserts
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let mut deleted = mv
            .clone()
            .join(
                affected_left,
                JoinType::LeftSemi,
                &left_alias_refs,
                &left_key_names,
                None,
            )?
            .select(keyed_join_output_columns(
                &view.parts(),
                IdentitySource::Stored,
            )?)?
            .union(
                mv.join(
                    affected_right_for_deletes,
                    JoinType::LeftSemi,
                    &right_alias_refs,
                    &right_key_names,
                    None,
                )?
                .select(keyed_join_output_columns(
                    &view.parts(),
                    IdentitySource::Stored,
                )?)?,
            )?;
        if let Some(right_only) = right_only_deletes {
            deleted = deleted.union(right_only)?;
        }
        let deletes = deleted
            .distinct()?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;

        let pair_keys = left_alias_names
            .into_iter()
            .chain(right_alias_names)
            .collect::<Vec<_>>();
        let mut sort_exprs = pair_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
        commit_ids.extend(
            append_dataframe(
                &view.output,
                &self.client,
                collapse_update_deletes(
                    &self.metadata,
                    &context,
                    &view.output,
                    inserts,
                    deletes,
                )
                .await?
                .sort_by(sort_exprs)?,
            )
            .await?
            .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_window.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_window.cursors)
            .await?;
        Ok(Some(epoch))
    }

    /// Rebuild a full join view from the full source state.
    pub async fn rebuild_full_join(&self, view: &FullJoinView) -> Result<i64> {
        self.register_full_join_view(view).await?;
        validate_full_join_view(view)?;

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.output.truncate(&self.client).await?;

        let left_baseline = self
            .source_baseline_for_filter(&view.left, view.left_filter.as_deref())
            .await?;
        let right_baseline = self
            .source_baseline_for_filter(&view.right, view.right_filter.as_deref())
            .await?;
        let mv_versions_before =
            output_partition_versions(&self.client, &view.output).await?;
        let mut to_versions = left_baseline.to_versions;
        to_versions.extend(right_baseline.to_versions);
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
                self.advance_cursors(&view.view_id, left_baseline.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_baseline.cursors)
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
        let right_keys = if view.right_keys.is_empty() {
            &view.join_keys
        } else {
            &view.right_keys
        };
        commit_ids.extend(
            self.sync_full_join_side_states(
                &view.view_id,
                &view.left,
                &view.right,
                &view.join_keys,
                right_keys,
                &view.key_exprs.left,
                &view.key_exprs.right,
                &join_side_state_columns(
                    &view.left,
                    &view.join_keys,
                    &view.key_exprs.left,
                    &view.left_value,
                    &view.output_columns,
                    JoinSide::Left,
                    view.left_filter.as_deref(),
                )?,
                &join_side_state_columns(
                    &view.right,
                    right_keys,
                    &view.key_exprs.right,
                    &view.right_value,
                    &view.output_columns,
                    JoinSide::Right,
                    view.right_filter.as_deref(),
                )?,
                view.null_safe,
            )
            .await?,
        );
        self.checkpoint_epoch_states(&record).await?;

        let context = refresh_session();
        let left_now = apply_side_filter(
            &context,
            filter_deletes(
                self.groups_table_frame(
                    &context,
                    &view.left,
                    left_baseline.groups.clone(),
                )?,
                change_column(&view.left),
            )?,
            &view.left.schema,
            view.left_filter.as_deref(),
        )?;
        let right_now = apply_side_filter(
            &context,
            filter_deletes(
                self.groups_table_frame(
                    &context,
                    &view.right,
                    right_baseline.groups.clone(),
                )?,
                change_column(&view.right),
            )?,
            &view.right.schema,
            view.right_filter.as_deref(),
        )?;
        let left_pairs = keyed_join_projection(
            &context,
            left_now.clone(),
            right_now.clone(),
            &view.parts(),
            JoinType::Left,
        )?;
        let right_pairs = keyed_join_projection(
            &context,
            left_now,
            right_now,
            &view.parts(),
            JoinType::Right,
        )?;
        // The pair projection carries each side's encoded identity; compose
        // them here and drop the per-side columns on the way out.
        let inserts = left_pairs.union(right_pairs)?.distinct()?.select(
            keyed_join_output_columns(&view.parts(), IdentitySource::EncodedSides)?,
        )?;
        commit_ids.extend(
            append_dataframe(
                &view.output,
                &self.client,
                inserts
                    .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                    .with_column(IVM_EPOCH_COLUMN, lit(epoch))?,
            )
            .await?
            .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_baseline.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_baseline.cursors)
            .await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }

    /// Persist a full join view spec (idempotent).
    pub async fn register_full_join_view(&self, view: &FullJoinView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.output)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a cross join view over two keyed sources.
    ///
    /// The pairs of the identities that changed on either side are rewritten;
    /// a pair whose both sides changed is deduplicated. A replay rewrites the
    /// same pairs, so no epoch guard is needed.
    pub async fn refresh_cross_join(&self, view: &CrossJoinView) -> Result<Option<i64>> {
        self.register_cross_join_view(view).await?;
        validate_cross_join_view(view)?;

        let left_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.left,
                view.left_filter.as_deref(),
            )
            .await?;
        let right_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.right,
                view.right_filter.as_deref(),
            )
            .await?;
        if left_window.added_files.is_empty() && right_window.added_files.is_empty() {
            return Ok(None);
        }
        let identity = left_window
            .identity
            .iter()
            .chain(right_window.identity.iter())
            .cloned()
            .collect::<Vec<_>>();
        let record = match self
            .begin_window(&view.view_id, &identity, &view.output)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, left_window.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_window.cursors)
                    .await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        let mut commit_ids = Vec::new();
        let context = refresh_session();

        let left_now = apply_side_filter(
            &context,
            filter_deletes(
                self.current_table_frame(&context, &view.left)?,
                change_column(&view.left),
            )?,
            &view.left.schema,
            view.left_filter.as_deref(),
        )?;
        let right_now = apply_side_filter(
            &context,
            filter_deletes(
                self.current_table_frame(&context, &view.right)?,
                change_column(&view.right),
            )?,
            &view.right.schema,
            view.right_filter.as_deref(),
        )?;
        let mv_batches = match single_side_join_mv_partitions(
            &view.output,
            &view.left,
            &left_window,
            &view.right,
            &right_window,
        ) {
            Some(restriction) => {
                self.current_table_frame_filtered_partitions(
                    &context,
                    &view.output,
                    Vec::new(),
                    &restriction,
                )
                .await?
            }
            None => self.current_table_frame(&context, &view.output)?,
        };
        let mv = mv_batches;

        let left_key_names = view
            .left
            .primary_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let right_key_names = view
            .right
            .primary_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let left_key_exprs = view
            .left
            .primary_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let right_key_exprs = view
            .right
            .primary_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let left_alias_names = view
            .left
            .primary_keys
            .iter()
            .map(|key| left_pk_alias(key))
            .collect::<Vec<_>>();
        let left_alias_refs = left_alias_names
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let right_alias_names = view
            .right
            .primary_keys
            .iter()
            .map(|key| right_pk_alias(key))
            .collect::<Vec<_>>();
        let right_alias_refs = right_alias_names
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let parts = view.parts();

        let mut inserts: Option<DataFrame> = None;
        let mut deletes: Option<DataFrame> = None;
        if !left_window.added_files.is_empty() {
            let delta_left = self.groups_table_frame(
                &context,
                &view.left,
                left_window.added_files.clone(),
            )?;
            let changed_left = delta_left.select(left_key_exprs)?.distinct()?;
            let left_rows = left_now.clone().join(
                changed_left.clone(),
                JoinType::LeftSemi,
                &left_key_names,
                &left_key_names,
                None,
            )?;
            inserts = Some(keyed_join_projection(
                &context,
                left_rows,
                right_now.clone(),
                &parts,
                JoinType::Inner,
            )?);
            deletes = Some(mv.clone().join(
                changed_left,
                JoinType::LeftSemi,
                &left_alias_refs,
                &left_key_names,
                None,
            )?);
        }
        if !right_window.added_files.is_empty() {
            let delta_right = self.groups_table_frame(
                &context,
                &view.right,
                right_window.added_files.clone(),
            )?;
            let changed_right = delta_right.select(right_key_exprs)?.distinct()?;
            let right_rows = right_now.clone().join(
                changed_right.clone(),
                JoinType::LeftSemi,
                &right_key_names,
                &right_key_names,
                None,
            )?;
            let term = keyed_join_projection(
                &context,
                left_now,
                right_rows,
                &parts,
                JoinType::Inner,
            )?;
            inserts = Some(match inserts {
                Some(existing) => existing.union(term)?.distinct()?,
                None => term,
            });
            let term = mv.join(
                changed_right,
                JoinType::LeftSemi,
                &right_alias_refs,
                &right_key_names,
                None,
            )?;
            deletes = Some(match deletes {
                Some(existing) => existing.union(term)?.distinct()?,
                None => term,
            });
        }
        let no_change =
            || report!("cross join view {} refreshed without changes", view.view_id);
        let inserts = inserts
            .ok_or_else(no_change)?
            .select(keyed_join_output_columns(
                &parts,
                IdentitySource::EncodedSides,
            )?)?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let deletes = deletes
            .ok_or_else(no_change)?
            .select(keyed_join_output_columns(&parts, IdentitySource::Stored)?)?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;

        let mut pair_keys = left_alias_names;
        pair_keys.extend(right_alias_names);
        let mut sort_exprs = pair_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
        commit_ids.extend(
            append_dataframe(
                &view.output,
                &self.client,
                collapse_update_deletes(
                    &self.metadata,
                    &context,
                    &view.output,
                    inserts,
                    deletes,
                )
                .await?
                .sort_by(sort_exprs)?,
            )
            .await?
            .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_window.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_window.cursors)
            .await?;
        Ok(Some(epoch))
    }

    /// Rebuild a cross join view from the full source states.
    pub async fn rebuild_cross_join(&self, view: &CrossJoinView) -> Result<i64> {
        self.register_cross_join_view(view).await?;
        validate_cross_join_view(view)?;

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.output.truncate(&self.client).await?;

        let left_baseline = self
            .source_baseline_for_filter(&view.left, view.left_filter.as_deref())
            .await?;
        let right_baseline = self
            .source_baseline_for_filter(&view.right, view.right_filter.as_deref())
            .await?;
        let mv_versions_before =
            output_partition_versions(&self.client, &view.output).await?;
        let mut to_versions = left_baseline.to_versions;
        to_versions.extend(right_baseline.to_versions);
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
                self.advance_cursors(&view.view_id, left_baseline.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_baseline.cursors)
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
        let left_now = apply_side_filter(
            &context,
            filter_deletes(
                self.groups_table_frame(
                    &context,
                    &view.left,
                    left_baseline.groups.clone(),
                )?,
                change_column(&view.left),
            )?,
            &view.left.schema,
            view.left_filter.as_deref(),
        )?;
        let right_now = apply_side_filter(
            &context,
            filter_deletes(
                self.groups_table_frame(
                    &context,
                    &view.right,
                    right_baseline.groups.clone(),
                )?,
                change_column(&view.right),
            )?,
            &view.right.schema,
            view.right_filter.as_deref(),
        )?;
        let parts = view.parts();
        let inserts = keyed_join_projection(
            &context,
            left_now,
            right_now,
            &parts,
            JoinType::Inner,
        )?
        .select(keyed_join_output_columns(
            &parts,
            IdentitySource::EncodedSides,
        )?)?
        .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        commit_ids.extend(
            append_dataframe(&view.output, &self.client, inserts)
                .await?
                .commit_ids,
        );

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_baseline.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_baseline.cursors)
            .await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }

    /// Persist a cross join view spec (idempotent).
    pub async fn register_cross_join_view(&self, view: &CrossJoinView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.output)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Rebuild an inner-join view from the full state of both sources.
    ///
    /// The output is truncated and refilled with the full join, published as
    /// the epoch `rebuild:<generation>`.
    pub async fn rebuild_join(&self, view: &JoinView) -> Result<i64> {
        self.register_join_view(view).await?;
        validate_join_view(view)?;
        let keyed = join_is_keyed(view);
        if !keyed {
            ensure_append_only(&view.left, &view.view_id)?;
            ensure_append_only(&view.right, &view.view_id)?;
        }

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.output.truncate(&self.client).await?;

        let left_baseline = self
            .source_baseline_for_filter(&view.left, view.left_filter.as_deref())
            .await?;
        let right_baseline = self
            .source_baseline_for_filter(&view.right, view.right_filter.as_deref())
            .await?;
        let to_versions = left_baseline
            .to_versions
            .iter()
            .chain(right_baseline.to_versions.iter())
            .cloned()
            .collect::<Vec<_>>();

        let mv_versions_before =
            output_partition_versions(&self.client, &view.output).await?;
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
                self.advance_cursors(&view.view_id, left_baseline.cursors)
                    .await?;
                self.advance_cursors(&view.view_id, right_baseline.cursors)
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

        // A rebuild starts a new generation.  Rebuild the side states from the
        // source baseline as well; otherwise rows that disappeared before the
        // rebuild would remain visible to later keyed lookups.
        if keyed {
            let right_keys = if view.right_keys.is_empty() {
                &view.join_keys
            } else {
                &view.right_keys
            };
            let key_exprs_empty = view
                .key_exprs
                .left
                .iter()
                .chain(&view.key_exprs.right)
                .all(|expr| expr.is_empty());
            let left_access = super::join_state::join_side_access(
                &view.left,
                &view.join_keys,
                key_exprs_empty,
                view.null_safe,
            );
            let right_access = super::join_state::join_side_access(
                &view.right,
                right_keys,
                key_exprs_empty,
                view.null_safe,
            );
            let left_state = self
                .ensure_join_side_state_for_access(
                    &view.view_id,
                    &view.left,
                    &view.join_keys,
                    StateRole::JoinLeft,
                    left_access,
                    false,
                )
                .await?;
            if let Some(state) = left_state {
                commit_ids.extend(
                    self.sync_join_side_state(
                        &view.left,
                        &state,
                        &view.join_keys,
                        &view.key_exprs.left,
                    )
                    .await?,
                );
            }
            let right_state = self
                .ensure_join_side_state_for_access(
                    &view.view_id,
                    &view.right,
                    right_keys,
                    StateRole::JoinRight,
                    right_access,
                    false,
                )
                .await?;
            if let Some(state) = right_state {
                commit_ids.extend(
                    self.sync_join_side_state(
                        &view.right,
                        &state,
                        right_keys,
                        &view.key_exprs.right,
                    )
                    .await?,
                );
            }
        }

        let context = refresh_session();
        let left_empty = left_baseline
            .groups
            .iter()
            .all(|group| group.files.is_empty());
        let right_empty = right_baseline
            .groups
            .iter()
            .all(|group| group.files.is_empty());
        if !left_empty && !right_empty {
            let joined = if keyed {
                let left = apply_side_filter(
                    &context,
                    filter_deletes(
                        self.groups_table_frame(
                            &context,
                            &view.left,
                            left_baseline.groups.clone(),
                        )?,
                        change_column(&view.left),
                    )?,
                    &view.left.schema,
                    view.left_filter.as_deref(),
                )?;
                let right = apply_side_filter(
                    &context,
                    filter_deletes(
                        self.groups_table_frame(
                            &context,
                            &view.right,
                            right_baseline.groups.clone(),
                        )?,
                        change_column(&view.right),
                    )?,
                    &view.right.schema,
                    view.right_filter.as_deref(),
                )?;
                keyed_join_projection(
                    &context,
                    left,
                    right,
                    &view.parts(),
                    JoinType::Inner,
                )?
                .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
                .with_column(IVM_EPOCH_COLUMN, lit(epoch))?
            } else {
                join_projection(
                    &context,
                    apply_side_filter(
                        &context,
                        filter_deletes(
                            self.groups_table_frame(
                                &context,
                                &view.left,
                                left_baseline.groups.clone(),
                            )?,
                            change_column(&view.left),
                        )?,
                        &view.left.schema,
                        view.left_filter.as_deref(),
                    )?,
                    apply_side_filter(
                        &context,
                        filter_deletes(
                            self.groups_table_frame(
                                &context,
                                &view.right,
                                right_baseline.groups.clone(),
                            )?,
                            change_column(&view.right),
                        )?,
                        &view.right.schema,
                        view.right_filter.as_deref(),
                    )?,
                    view,
                )?
                .with_column(IVM_EPOCH_COLUMN, lit(epoch))?
            };
            commit_ids.extend(
                append_dataframe(&view.output, &self.client, joined)
                    .await?
                    .commit_ids,
            );
        }

        // The right-key pair index and optional output-state mirror are part
        // of the same rebuilt epoch.
        if keyed {
            let (index, ids) = self.ensure_join_pair_index(view, &view.output).await?;
            commit_ids.extend(ids);
            if let Some(index) = index {
                commit_ids.extend(self.sync_join_pair_index(&view.output, &index).await?);
            }
        }
        if let Some(state) = &view.state {
            commit_ids.extend(self.sync_join_state(&view.output, state).await?);
        }
        self.checkpoint_epoch_states(&record).await?;

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_baseline.cursors)
            .await?;
        self.advance_cursors(&view.view_id, right_baseline.cursors)
            .await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }
}

#[cfg(test)]
mod identity_encoding_tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array, StringArray, StructArray};
    use arrow::buffer::NullBuffer;
    use datafusion::datasource::memory::MemTable;

    fn struct_type() -> DataType {
        DataType::Struct(Fields::from(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Utf8, true),
        ]))
    }

    /// A struct key encodes field by field with length prefixes, so values
    /// whose text forms could run together stay distinct, and NULL is `n`.
    #[test_log::test(tokio::test)]
    async fn struct_keys_encode_field_by_field() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", struct_type(), true),
            Field::new("id", DataType::Int64, false),
        ]));
        let points = StructArray::new(
            Fields::from(vec![
                Field::new("a", DataType::Utf8, true),
                Field::new("b", DataType::Utf8, true),
            ]),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    Some("ab"),
                    Some("a"),
                    None,
                ])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("bc"), Some("c"), None, None])),
            ],
            Some(NullBuffer::from(vec![true, true, true, false])),
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(points),
                Arc::new(Int64Array::from_iter_values(0..4)),
            ],
        )
        .unwrap();
        let context = refresh_session();
        context
            .register_table(
                "t",
                Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
            )
            .unwrap();
        let encoded = encoded_identity_part(col("s"), &struct_type())
            .unwrap()
            .alias("identity");
        let batches = context
            .table("t")
            .await
            .unwrap()
            .select(vec![col("id"), encoded])
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let identities = batch.column(1);
            for row in 0..batch.num_rows() {
                rows.push(
                    arrow::util::display::array_value_to_string(identities, row).unwrap(),
                );
            }
        }
        assert_eq!(rows[3], "n", "a NULL struct encodes as n: {rows:?}");
        assert_ne!(
            rows[0], rows[1],
            "(\"a\", \"bc\") and (\"ab\", \"c\") must not collide: {rows:?}"
        );
        assert_ne!(
            rows[0], rows[2],
            "a NULL field must change the identity: {rows:?}"
        );
        assert_ne!(rows[1], rows[2]);
    }
}

#[cfg(test)]
mod join_key_identity_tests {
    use super::join_keys_are_primary_key;

    #[test]
    fn join_keys_match_primary_key_in_any_order() {
        let join = ["order_item_id", "order_no", "src_sys"].map(str::to_string);
        let primary = ["src_sys", "order_no", "order_item_id"].map(str::to_string);
        assert!(join_keys_are_primary_key(&join, &primary));
    }

    #[test]
    fn join_key_subset_is_not_the_primary_key() {
        let join = ["order_no", "src_sys"].map(str::to_string);
        let primary = ["src_sys", "order_no", "order_item_id"].map(str::to_string);
        assert!(!join_keys_are_primary_key(&join, &primary));
    }
}

#[cfg(test)]
mod side_state_lookup_tests {
    use super::*;
    use crate::metadata::StateRole;
    use crate::table::IvmTableOptions;
    use crate::{full_join_view_schema_for, keyed_join_output_primary_keys};
    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("g", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
            Field::new("op", DataType::Utf8, false),
        ]))
    }

    fn batch(rows: &[(i64, String, i64)]) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|row| row.1.as_str()),
                )),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|_| "insert"))),
            ],
        )
        .unwrap()
    }

    /// The binary side-state lookup must return every matching left row for a
    /// high-cardinality join key, including an unsorted contribution.
    #[test_log::test(tokio::test)]
    async fn side_state_lookup_returns_every_high_cardinality_key() {
        let runtime = IvmRuntime::from_env().await.unwrap();
        runtime.init_schema().await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let suffix = uuid::Uuid::new_v4().simple();
        let base = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_side_lookup_l_{suffix}"),
                    format!("file://{}/l", dir.path().display()),
                    schema(),
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column("op"),
            )
            .await
            .unwrap();
        let right = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_side_lookup_r_{suffix}"),
                    format!("file://{}/r", dir.path().display()),
                    schema(),
                )
                .with_primary_keys(vec!["k".to_string()])
                .with_cdc_column("op"),
            )
            .await
            .unwrap();
        let output = runtime
            .create_table(
                IvmTableOptions::new(
                    format!("ivm_side_lookup_out_{suffix}"),
                    format!("file://{}/out", dir.path().display()),
                    full_join_view_schema_for(
                        &schema(),
                        &schema(),
                        &["k".to_string()],
                        &["k".to_string()],
                        &["g".to_string()],
                        "v",
                        "v",
                    )
                    .unwrap(),
                )
                .with_primary_keys(keyed_join_output_primary_keys(
                    &["k".to_string()],
                    &["k".to_string()],
                )),
            )
            .await
            .unwrap();

        let rows = 100_000usize;
        let mut left_rows = Vec::with_capacity(8192);
        for key in 1..=rows {
            left_rows.push((key as i64, format!("g{key}"), key as i64));
            if left_rows.len() == 8192 || key == rows {
                base.append_batch(runtime.client(), batch(&left_rows))
                    .await
                    .unwrap();
                left_rows.clear();
            }
        }
        let mut right_rows = Vec::with_capacity(8192);
        for key in 1..=10_000 {
            right_rows.push((key as i64, format!("g{key}"), key as i64));
            if right_rows.len() == 8192 || key == 10_000 {
                right
                    .append_batch(runtime.client(), batch(&right_rows))
                    .await
                    .unwrap();
                right_rows.clear();
            }
        }

        let view = FullJoinView::new(
            format!("ivm_side_lookup_{suffix}"),
            base,
            right,
            output,
            "g",
            "v",
            "v",
        );
        runtime.refresh_full_join(&view).await.unwrap().unwrap();
        let state = runtime
            .metadata()
            .get_state(&view.view_id, StateRole::JoinLeft)
            .await
            .unwrap()
            .expect("left side state");
        let state = runtime.open_table_by_id(&state.table_id).await.unwrap();

        // Shuffle so the contribution is not in key order.
        let mut keys = (1..=10_000)
            .map(|key| format!("g{key}"))
            .collect::<Vec<_>>();
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        for index in (1..keys.len()).rev() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            keys.swap(index, (seed as usize) % (index + 1));
        }
        let context = crate::runtime::install_keyed_lookup_planner(SessionContext::new());
        let contribution = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("g", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from_iter_values(
                keys.iter().map(String::as_str),
            ))],
        )
        .unwrap();
        let contribution = context.read_batches(vec![contribution]).unwrap();
        let frame = runtime
            .lookup_left_rows_for_keys(
                &context,
                &full_join_probe(&view),
                Some(&state),
                contribution,
                true,
            )
            .await
            .unwrap();
        let batches = frame.collect().await.unwrap();
        let mut seen = std::collections::HashSet::new();
        for batch in &batches {
            let schema = batch.schema();
            let column = batch
                .column(schema.index_of("k").unwrap())
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                seen.insert(column.value(row));
            }
        }
        assert_eq!(
            seen.len(),
            keys.len(),
            "the side-state lookup returned {} of {} keys",
            seen.len(),
            keys.len()
        );
    }
}
