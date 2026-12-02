// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! A keyed LakeSoul fact table joined to an external right side.
//!
//! The external side (a foreign table or an external file table) has no
//! LakeSoul metadata, no partition versions and no changelog.  The view
//! refreshes only when its keyed left source changes: each refresh reads the
//! external table's current content for the affected join keys and rewrites
//! the pairs of the affected left rows.  A change in the external content
//! does not retract or update existing output rows; a rebuild re-reads it.
//!
//! Semantics are deliberately those of a processing-time lookup join: the
//! output of one left row reflects the external content at the refresh that
//! last touched it.

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::scalar::ScalarValue;

use super::*;
use crate::external::{
    ExternalSourceSpec, IVM_EXT_ID_COLUMN, external_row_identity_expr, resolver,
};
use crate::table::IvmTable;

/// Maximum number of distinct join keys one refresh pushes to the external
/// scan as a key filter.  A larger window (a bulk fact change) reads the
/// external table in full and joins by key instead.
const EXTERNAL_JOIN_MAX_KEY_FILTERS: usize = 4096;

/// A keyed fact table joined to one external dimension source.
#[derive(Debug, Clone)]
pub struct ExternalJoinView {
    /// The view id.
    pub view_id: String,
    /// The keyed left source (the fact side).
    pub left: IvmTable,
    /// The external right side.
    pub external: ExternalSourceSpec,
    /// The materialized view table, keyed by the left primary keys (plus the
    /// per-match identity column when the join is not unique).
    pub output: IvmTable,
    /// The left equi-join keys; the output key columns.
    pub join_keys: Vec<String>,
    /// The external equi-join keys, parallel to [`Self::join_keys`]; empty
    /// means the keys share their names with the left side.
    pub right_keys: Vec<String>,
    /// The rendered key expressions, aligned with [`Self::join_keys`]; an
    /// empty entry means that key is a plain column of that side.
    pub key_exprs: JoinKeyExprs,
    /// The output columns; each carries the payload of one side.
    pub output_columns: Vec<JoinOutputColumn>,
    /// An optional filter the contributing left rows must satisfy.
    pub left_filter: Option<String>,
    /// An optional filter the referenced external rows must satisfy; a left
    /// row whose match is filtered out keeps NULLs.
    pub right_filter: Option<String>,
    /// Whether the external source's declared unique key equals the join
    /// keys, so the output is keyed by the left row alone.
    pub unique: bool,
}

impl ExternalJoinView {
    /// The external side's join keys: [`Self::right_keys`] or, when empty,
    /// the left key names.
    pub fn external_join_keys(&self) -> &[String] {
        if self.right_keys.is_empty() {
            &self.join_keys
        } else {
            &self.right_keys
        }
    }

    /// The MV's primary keys: the left primary keys plus, for a non-unique
    /// join, the per-match identity column.
    pub fn output_primary_keys(&self) -> Vec<String> {
        let mut keys = self.left.primary_keys.clone();
        if !self.unique && !keys.iter().any(|key| key == IVM_EXT_ID_COLUMN) {
            keys.push(IVM_EXT_ID_COLUMN.to_string());
        }
        keys
    }

    fn to_spec(&self) -> ViewSpec {
        ViewSpec::ExternalJoin {
            view_id: self.view_id.clone(),
            left_table_id: self.left.table_id.clone(),
            external: self.external.clone(),
            output_table_id: self.output.table_id.clone(),
            join_keys: self.join_keys.clone(),
            right_keys: self.right_keys.clone(),
            key_exprs: self.key_exprs.clone(),
            output_columns: self.output_columns.clone(),
            left_filter: self.left_filter.clone(),
            right_filter: self.right_filter.clone(),
            unique: self.unique,
        }
    }
}

/// The schema of an [`ExternalJoinView`] output: the join keys, the selected
/// payload columns (the external side's are nullable), the left primary keys
/// that are not join keys, the per-match identity column for a non-unique
/// join, the row kind and the epoch.
#[allow(clippy::too_many_arguments)]
pub fn external_join_view_schema_for(
    left_schema: &Schema,
    external_schema: &Schema,
    left_primary_keys: &[String],
    join_keys: &[String],
    key_exprs: &JoinKeyExprs,
    output_columns: &[JoinOutputColumn],
    unique: bool,
) -> Result<SchemaRef> {
    if left_primary_keys.is_empty() {
        return Err(report!(
            "an external join view needs a primary key on the left source"
        ));
    }
    if !unique && external_schema.field_with_name(IVM_EXT_ID_COLUMN).is_ok() {
        return Err(report!(
            "an external table may not declare the reserved column {IVM_EXT_ID_COLUMN}"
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
        external_schema,
        output_columns,
        false,
        true,
    )?);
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
    if !unique {
        fields.push(Arc::new(Field::new(
            IVM_EXT_ID_COLUMN,
            DataType::Utf8,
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
    Ok(Arc::new(Schema::new(fields)))
}

/// Validate that an external join view can be maintained.
fn validate_external_join_view(view: &ExternalJoinView) -> Result<()> {
    if view.join_keys.is_empty() {
        return Err(report!(
            "external join view {} needs at least one join key",
            view.view_id
        ));
    }
    if view.left.primary_keys.is_empty() {
        return Err(report!(
            "external join view {} needs a primary key on the left source",
            view.view_id
        ));
    }
    if !view.right_keys.is_empty() && view.right_keys.len() != view.join_keys.len() {
        return Err(report!(
            "external join view {}: the right keys must match the join keys",
            view.view_id
        ));
    }
    if view.key_exprs.right.iter().any(|expr| !expr.is_empty()) {
        return Err(report!(
            "external join view {}: the external join keys must be plain columns",
            view.view_id
        ));
    }
    for (index, key) in view.join_keys.iter().enumerate() {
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
                        "external join view {}: join key {key} is not in the left source",
                        view.view_id
                    )
                })?;
            }
        }
    }
    for key in view.external_join_keys() {
        if view.external.schema.field_with_name(key).is_err() {
            return Err(report!(
                "external join view {}: join key {key} is not in the external table",
                view.view_id
            ));
        }
    }
    for key in &view.external.unique_keys {
        if view.external.schema.field_with_name(key).is_err() {
            return Err(report!(
                "external join view {}: declared unique key {key} is not in the \
                 external table",
                view.view_id
            ));
        }
    }
    if !view.unique {
        let all_null = all_null_identity_encoding(&view.external.schema);
        for name in view
            .output_columns
            .iter()
            .map(|column| column.name.as_str())
        {
            if name == IVM_EXT_ID_COLUMN || name.starts_with("__ivm_") {
                return Err(report!(
                    "external join view {}: output column {name} may not use the \
                     reserved __ivm_ prefix",
                    view.view_id
                ));
            }
        }
        let _ = all_null;
    }
    if let Some(filter) = &view.left_filter {
        let context = refresh_session_local();
        parse_filter(&context, &view.left.schema, filter)?;
    }
    if let Some(filter) = &view.right_filter {
        let context = refresh_session_local();
        parse_filter(&context, &view.external.schema, filter)?;
    }
    Ok(())
}

/// The `LEFT JOIN` projection of an external join: the left rows with their
/// matched external payload (NULL without a match), the left identities and,
/// for a non-unique join, the per-match row identity.
pub(crate) fn external_join_projection(
    context: &SessionContext,
    left: DataFrame,
    right: DataFrame,
    view: &ExternalJoinView,
) -> Result<DataFrame> {
    let key_names = view
        .join_keys
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let mut left_columns = join_side_key_columns(
        context,
        left.schema(),
        &view.join_keys,
        &view.key_exprs.left,
        &[],
        JoinSide::Left,
    )?;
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
        context,
        right.schema(),
        &view.join_keys,
        &view.key_exprs.right,
        view.external_join_keys(),
        JoinSide::Right,
    )?;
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
    if !view.unique {
        // The identity is computed on the external frame, before the join: an
        // unmatched left row pads it with NULL, which the output coalesces to
        // the all-NULL encoding below.
        let identity = external_row_identity_expr(
            &view
                .external
                .schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect::<Vec<_>>(),
        )?;
        right_columns.push(col(IVM_EXT_ID_COLUMN));
        let right = right
            .with_column(IVM_EXT_ID_COLUMN, identity)?
            .select(right_columns)?;
        return external_join_join_and_select(context, left, right, view, &key_names);
    }
    let right = right.select(right_columns)?;
    external_join_join_and_select(context, left, right, view, &key_names)
}

/// Join the projected sides and select the output columns.
fn external_join_join_and_select(
    _context: &SessionContext,
    left: DataFrame,
    right: DataFrame,
    view: &ExternalJoinView,
    key_names: &[&str],
) -> Result<DataFrame> {
    let right_key_names = view
        .join_keys
        .iter()
        .map(|key| format!("__right_{key}"))
        .collect::<Vec<_>>();
    let right_key_refs = right_key_names
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let joined = left.join(right, JoinType::Left, key_names, &right_key_refs, None)?;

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
    for key in &view.left.primary_keys {
        if view.join_keys.contains(key) {
            continue;
        }
        output.push(col(key.as_str()));
    }
    if !view.unique {
        // An unmatched left row has a NULL identity; the all-NULL encoding is
        // the identity of the NULL-padded pair.
        let all_null = all_null_identity_encoding(&view.external.schema);
        let identity = col(IVM_EXT_ID_COLUMN);
        output.push(
            datafusion::logical_expr::when(
                identity.clone().is_null(),
                lit(all_null.as_str()),
            )
            .otherwise(identity)?
            .alias(IVM_EXT_ID_COLUMN),
        );
    }
    Ok(joined.select(output)?)
}

/// The identity encoding of an all-NULL external row (`n` per column).
fn all_null_identity_encoding(schema: &Schema) -> String {
    "n".repeat(schema.fields().len())
}

/// Read the external rows whose join keys occur in `keys`.
///
/// The distinct keys are collected (bounded) and pushed down as a key filter;
/// an empty key set yields an empty frame, and a bulk change beyond the cap
/// reads the external table in full and joins by key instead.
async fn external_rows_for_keys(
    context: &SessionContext,
    view: &ExternalJoinView,
    keys: DataFrame,
) -> Result<DataFrame> {
    let provider = resolver().provider(&view.external).await?;
    let table = crate::external::external_scan_frame(context, provider)?;
    let rows = count_frame_rows(keys.clone()).await?;
    if rows == 0 {
        // No key to look up: nothing matches, so every left row keeps NULLs.
        return crate::external::empty_external_frame(context, &view.external.schema);
    }
    if rows > EXTERNAL_JOIN_MAX_KEY_FILTERS as u64 {
        // A bulk change: scan the external table in full and let the join
        // select the matches.
        return Ok(table);
    }
    let batches = collect_frame_batches(keys).await?;
    let Some(filter) = external_key_filter(view, &batches)? else {
        // Every key is NULL: nothing can match.
        return crate::external::empty_external_frame(context, &view.external.schema);
    };
    Ok(table.filter(filter)?)
}

/// Collect a frame's batches into the driver.
async fn collect_frame_batches(
    frame: DataFrame,
) -> Result<Vec<arrow::record_batch::RecordBatch>> {
    use futures::StreamExt;
    let mut stream = frame.execute_stream().await?;
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.num_rows() > 0 {
            batches.push(batch);
        }
    }
    Ok(batches)
}

/// Build the pushdown filter `(k1 = v1 AND k2 = v2) OR ...` over the external
/// key columns.  `None` when every key row is all-NULL: a NULL key never
/// matches.
fn external_key_filter(
    view: &ExternalJoinView,
    batches: &[arrow::record_batch::RecordBatch],
) -> Result<Option<Expr>> {
    let key_names = view.external_join_keys().to_vec();
    let mut disjuncts: Vec<Expr> = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut conjuncts = Vec::with_capacity(key_names.len());
            let mut any_value = false;
            for (index, name) in key_names.iter().enumerate() {
                let field =
                    view.external.schema.field_with_name(name).map_err(|_| {
                        report!("external join key {name} is not a column")
                    })?;
                let scalar = ScalarValue::try_from_array(batch.column(index), row)?;
                if matches!(scalar, ScalarValue::Null) {
                    // A NULL key never matches; the row simply produces no
                    // match, so the LEFT JOIN pads it.
                    continue;
                }
                any_value = true;
                let literal = match field.data_type() {
                    DataType::Utf8 => Expr::Literal(scalar, None),
                    _ => Expr::Cast(datafusion::logical_expr::Cast::new(
                        Box::new(Expr::Literal(scalar, None)),
                        field.data_type().clone(),
                    )),
                };
                conjuncts.push(col(name.as_str()).eq(literal));
            }
            if !any_value {
                continue;
            }
            let conjunct = conjuncts
                .into_iter()
                .reduce(|left, right| left.and(right))
                .expect("at least one conjunct");
            disjuncts.push(conjunct);
        }
    }
    Ok(disjuncts.into_iter().reduce(|left, right| left.or(right)))
}

impl IvmRuntime {
    /// Register an external join view and persist its spec.
    pub async fn register_external_join_view(
        &self,
        view: &ExternalJoinView,
    ) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.output)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a fact left join against an external table: the pairs of every
    /// changed left row are rewritten against the external content as of this
    /// refresh.
    pub async fn refresh_external_join(
        &self,
        view: &ExternalJoinView,
    ) -> Result<Option<i64>> {
        self.register_external_join_view(view).await?;
        validate_external_join_view(view)?;

        let left_window = self
            .collect_source_window_for_filter(
                &view.view_id,
                &view.left,
                view.left_filter.as_deref(),
            )
            .await?;
        if left_window.added_files.is_empty() {
            return Ok(None);
        }
        let record = match self
            .begin_window(&view.view_id, &left_window.identity, &view.output)
            .await?
        {
            WindowStart::AlreadyApplied(epoch) => {
                self.advance_cursors(&view.view_id, left_window.cursors)
                    .await?;
                return Ok(Some(epoch));
            }
            WindowStart::Apply(record) => record,
        };
        let epoch = record.epoch;
        self.checkpoint_epoch_states(&record).await?;

        let context = refresh_session_local();
        // The raw window delta carries every changed key, delete tombstones
        // included: the affected set must retract the pairs of a deleted left
        // row even though the current state has no row for it.
        let delta = self.groups_table_frame(
            &context,
            &view.left,
            left_window.added_files.clone(),
        )?;
        // Every pair of an affected left row is rewritten; a replay deletes
        // and re-inserts the same pairs, so no extra epoch guard is needed.
        let key_exprs = view
            .left
            .primary_keys
            .iter()
            .map(|key| col(key.as_str()))
            .collect::<Vec<_>>();
        let affected = delta.clone().select(key_exprs.clone())?.distinct()?;

        // The changed keys' current rows (delete tombstones dropped) drive the
        // lookups and the inserted pairs.
        let left_now = filter_deletes(delta, change_column(&view.left))?;
        let left_now = if let Some(filter) = view.left_filter.as_deref() {
            left_now.filter(parse_filter(&context, &view.left.schema, filter)?)?
        } else {
            left_now
        };
        // A computed key is materialized under its join name.
        let left_now = with_computed_keys(
            &context,
            left_now,
            &view.key_exprs.left,
            &view.join_keys,
        )?;

        let keys = left_now
            .clone()
            .select(
                view.join_keys
                    .iter()
                    .map(|key| col(key.as_str()))
                    .collect::<Vec<_>>(),
            )?
            .distinct()?;
        let right_now = external_rows_for_keys(&context, view, keys).await?;
        let right_now = if let Some(filter) = view.right_filter.as_deref() {
            right_now.filter(parse_filter(&context, &view.external.schema, filter)?)?
        } else {
            right_now
        };

        // The output rows of the affected left rows, for the retractions.
        let mv = self
            .lookup_output_side(
                &context,
                &view.output,
                &affected,
                &view.left.primary_keys,
                &view.left.primary_keys,
            )
            .await?;

        let projection = external_join_projection(&context, left_now, right_now, view)?;
        let mut inserts = null_safe_identity_join(
            &context,
            projection.clone(),
            affected.clone(),
            &view.left.primary_keys,
            JoinType::LeftSemi,
        )?;
        let already = mv
            .clone()
            .filter(col(IVM_EPOCH_COLUMN).eq(lit(epoch)))?
            .select(
                view.output_primary_keys()
                    .iter()
                    .map(|key| col(key.as_str()))
                    .collect::<Vec<_>>(),
            )?
            .distinct()?;
        inserts = null_safe_identity_join(
            &context,
            inserts,
            already,
            &view.left.primary_keys,
            JoinType::LeftAnti,
        )?
        .select(external_join_output_columns(view))?
        .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let deletes = null_safe_identity_join(
            &context,
            mv,
            affected,
            &view.left.primary_keys,
            JoinType::LeftSemi,
        )?
        .filter(col(IVM_EPOCH_COLUMN).not_eq(lit(epoch)))?
        .select(external_join_output_columns(view))?
        .with_column(IVM_ROW_KINDS_COLUMN, lit("delete"))?
        .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;

        let mut sort_exprs = key_exprs;
        sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
        let commit_ids = append_dataframe(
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
        .commit_ids;
        self.checkpoint_epoch_states(&record).await?;

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_window.cursors)
            .await?;
        Ok(Some(epoch))
    }

    /// Rebuild an external join view from the full left state and the current
    /// external content.
    pub async fn rebuild_external_join(&self, view: &ExternalJoinView) -> Result<i64> {
        self.register_external_join_view(view).await?;
        validate_external_join_view(view)?;

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.output.truncate(&self.client).await?;

        let left_baseline = self
            .source_baseline_for_filter(&view.left, view.left_filter.as_deref())
            .await?;
        let mv_versions_before =
            output_partition_versions(&self.client, &view.output).await?;
        let record = match self
            .metadata
            .begin_epoch(
                &view.view_id,
                &format!("rebuild:{generation}"),
                &left_baseline.to_versions,
                &mv_versions_before,
            )
            .await?
        {
            BeginEpoch::Committed(record) => {
                self.advance_cursors(&view.view_id, left_baseline.cursors)
                    .await?;
                self.metadata
                    .set_view_status(&view.view_id, "active")
                    .await?;
                return Ok(record.epoch);
            }
            BeginEpoch::Created(record) | BeginEpoch::Pending(record) => record,
        };
        let epoch = record.epoch;

        let context = refresh_session_local();
        let left_now = filter_deletes(
            self.groups_table_frame(&context, &view.left, left_baseline.groups.clone())?,
            change_column(&view.left),
        )?;
        let left_now = if let Some(filter) = view.left_filter.as_deref() {
            left_now.filter(parse_filter(&context, &view.left.schema, filter)?)?
        } else {
            left_now
        };
        let left_now = with_computed_keys(
            &context,
            left_now,
            &view.key_exprs.left,
            &view.join_keys,
        )?;
        let provider = resolver().provider(&view.external).await?;
        let right_now = crate::external::external_scan_frame(&context, provider)?;
        let right_now = if let Some(filter) = view.right_filter.as_deref() {
            right_now.filter(parse_filter(&context, &view.external.schema, filter)?)?
        } else {
            right_now
        };

        let inserts = external_join_projection(&context, left_now, right_now, view)?
            .select(external_join_output_columns(view))?
            .with_column(IVM_ROW_KINDS_COLUMN, lit("insert"))?
            .with_column(IVM_EPOCH_COLUMN, lit(epoch))?;
        let commit_ids = append_dataframe(&view.output, &self.client, inserts)
            .await?
            .commit_ids;
        self.checkpoint_epoch_states(&record).await?;

        let mv_versions = output_partition_versions(&self.client, &view.output).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, left_baseline.cursors)
            .await?;
        self.metadata
            .set_view_status(&view.view_id, "active")
            .await?;
        Ok(epoch)
    }
}

/// The output columns of an external join, as expressions over the refreshed
/// frame: the join keys, the payload columns, the left primary keys that are
/// not join keys and, for a non-unique join, the identity column.
fn external_join_output_columns(view: &ExternalJoinView) -> Vec<Expr> {
    let mut output = view
        .join_keys
        .iter()
        .map(|key| col(key.as_str()))
        .collect::<Vec<_>>();
    output.extend(
        view.output_columns
            .iter()
            .map(|column| col(column.name.as_str())),
    );
    for key in &view.left.primary_keys {
        if view.join_keys.contains(key) {
            continue;
        }
        output.push(col(key.as_str()));
    }
    if !view.unique {
        output.push(col(IVM_EXT_ID_COLUMN));
    }
    output
}
