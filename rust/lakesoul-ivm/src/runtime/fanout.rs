// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! The fan-out view: one keyed source row becomes one MV row per element of
//! a list column (or of a list-returning scalar UDF over one column).

use super::*;
use arrow::array::{Array, ListArray, StringArray, StructArray};
use arrow::record_batch::RecordBatch;
use arrow_schema::FieldRef;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::registry::FunctionRegistry;

/// A fan-out over one keyed source.
///
/// A refresh re-evaluates the parents the source window changed: the new
/// element list decoded from each parent's current row is diffed, by
/// position, against the children the MV already holds for that parent —
// unchanged positions are not rewritten, so an append-mostly list (the
/// common case) costs one row per append. No auxiliary state table is kept:
/// the old children are read back from the MV through the same keyed lookup
/// the row view uses, restricted to the changed parent keys.
#[derive(Debug, Clone)]
pub struct FanOutView {
    /// The view id.
    pub view_id: String,
    /// The keyed source table.
    pub source: IvmTable,
    /// The materialized view table (keyed by the parent primary key plus
    /// [`IVM_FANOUT_POS_COLUMN`]).
    pub mv: IvmTable,
    /// The parent columns materialized beyond the primary key.
    pub payload_columns: Vec<String>,
    /// Every element field, in struct order.
    pub element_fields: Vec<(String, DataType)>,
    /// The scalar UDF producing the list; `None` reads the list column
    /// itself.
    pub udf: Option<String>,
    /// The single parent column the unnest reads.
    pub source_column: String,
    /// Only parent rows satisfying this filter contribute elements.
    pub filter: Option<String>,
}

impl FanOutView {
    fn to_spec(&self) -> ViewSpec {
        ViewSpec::FanOut {
            view_id: self.view_id.clone(),
            source_table_id: self.source.table_id.clone(),
            mv_table_id: self.mv.table_id.clone(),
            payload_columns: self.payload_columns.clone(),
            element_fields: self
                .element_fields
                .iter()
                .map(|(name, data_type)| FanOutFieldSpec {
                    name: name.clone(),
                    result: encode_data_type(data_type).unwrap_or_default(),
                })
                .collect(),
            udf: self.udf.clone(),
            source_column: self.source_column.clone(),
            filter: self.filter.clone(),
        }
    }
}

/// The schema of a [`FanOutView`] materialized view: the parent primary key,
/// the element position, the selected payload columns, every element field,
/// then the row kind and epoch columns.
pub fn fanout_mv_schema_for(
    source_schema: &Schema,
    parent_keys: &[String],
    payload_columns: &[String],
    element_fields: &[(String, DataType)],
) -> Result<SchemaRef> {
    let mut fields: Vec<FieldRef> = Vec::new();
    for key in parent_keys {
        fields.push(Arc::new(
            source_schema
                .field_with_name(key)
                .map_err(|_| {
                    report!("fan-out parent key {key} is not part of the schema")
                })?
                .clone(),
        ));
    }
    fields.push(Arc::new(Field::new(
        IVM_FANOUT_POS_COLUMN,
        DataType::Int64,
        false,
    )));
    for column in payload_columns {
        fields.push(Arc::new(
            source_schema
                .field_with_name(column)
                .map_err(|_| {
                    report!("fan-out payload column {column} is not part of the schema")
                })?
                .clone(),
        ));
    }
    for (name, data_type) in element_fields {
        fields.push(Arc::new(Field::new(name, data_type.clone(), true)));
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

async fn validate_fanout_view(view: &FanOutView) -> Result<()> {
    if view.source.primary_keys.is_empty() {
        return Err(report!(
            "fan-out view {}: source {} has no primary key",
            view.view_id,
            view.source.table_name
        ));
    }
    for column in view
        .payload_columns
        .iter()
        .chain(std::iter::once(&view.source_column))
    {
        if view.source.schema.field_with_name(column).is_err() {
            return Err(report!(
                "fan-out view {}: column {column} is not part of the source schema",
                view.view_id
            ));
        }
    }
    if view.element_fields.is_empty() {
        return Err(report!(
            "fan-out view {}: the element struct has no fields",
            view.view_id
        ));
    }
    let mut names: Vec<&str> = view
        .source
        .primary_keys
        .iter()
        .map(String::as_str)
        .chain(view.payload_columns.iter().map(String::as_str))
        .collect();
    for (name, _) in &view.element_fields {
        if names.contains(&name.as_str()) {
            return Err(report!(
                "fan-out view {}: element field {name} collides with a parent column",
                view.view_id
            ));
        }
        names.push(name.as_str());
    }
    if names.contains(&IVM_FANOUT_POS_COLUMN) {
        return Err(report!(
            "fan-out view {}: a column is already named {IVM_FANOUT_POS_COLUMN}",
            view.view_id
        ));
    }
    Ok(())
}

/// The materialized columns of a fan-out row, before `rowKinds`/`__ivm_epoch`:
/// parent keys, position, payload, then element fields.
fn fanout_value_columns(view: &FanOutView) -> Vec<String> {
    let mut columns = view.source.primary_keys.clone();
    columns.push(IVM_FANOUT_POS_COLUMN.to_string());
    columns.extend(view.payload_columns.iter().cloned());
    columns.extend(view.element_fields.iter().map(|(name, _)| name.clone()));
    columns
}

fn fanout_child_key(parent_key: &[ScalarValue], pos: i64) -> String {
    let mut key = String::new();
    for value in parent_key {
        key.push_str(&format!("{value:?}"));
        key.push('\u{1f}');
    }
    key.push_str(&pos.to_string());
    key
}

/// Decode the element lists of `frame`'s rows into child rows keyed by
/// (parent key, position). `frame` must be the parents' current state,
/// already delete- and filter-applied by the caller.
async fn decode_fanout_children(
    context: &SessionContext,
    view: &FanOutView,
    frame: DataFrame,
) -> Result<HashMap<String, Vec<ScalarValue>>> {
    let udf = match &view.udf {
        Some(name) => Some(
            FunctionRegistry::udf(context, name).map_err(|error| {
                report!(
                    "fan-out view {}: scalar UDF {name} is not registered in the refresh session: {error}",
                    view.view_id
                )
            })?,
        ),
        None => None,
    };
    let mut children: HashMap<String, Vec<ScalarValue>> = HashMap::new();
    for batch in frame.collect().await? {
        let column = |name: &str| -> Result<arrow::array::ArrayRef> {
            batch.column_by_name(name).cloned().ok_or_else(|| {
                report!(
                    "fan-out view {}: column {name} missing from the parent frame",
                    view.view_id
                )
            })
        };
        let lists = match &udf {
            Some(udf) => {
                // Evaluate the UDF over this batch's argument column through
                // the session, so the registered function definition is the
                // one the planner saw. One output row per input row, in
                // order; positions are assigned from the list itself.
                let field = batch
                    .schema()
                    .field_with_name(&view.source_column)
                    .map_err(|_| {
                        report!(
                            "fan-out view {}: column {} missing from the parent frame",
                            view.view_id,
                            view.source_column
                        )
                    })?
                    .clone();
                let sub = RecordBatch::try_new(
                    Arc::new(arrow_schema::Schema::new(vec![field])),
                    vec![column(&view.source_column)?],
                )?;
                let frame = context
                    .read_batch(sub)?
                    .select(vec![udf.call(vec![col(view.source_column.as_str())])])?;
                let mut arrays: Vec<arrow::array::ArrayRef> = Vec::new();
                for out in frame.collect().await? {
                    arrays.push(out.column(0).clone());
                }
                if arrays.len() == 1 {
                    arrays.remove(0)
                } else {
                    let refs: Vec<&dyn Array> =
                        arrays.iter().map(|array| array.as_ref()).collect();
                    arrow::compute::kernels::concat::concat(&refs)?
                }
            }
            None => column(&view.source_column)?,
        };
        let lists = lists.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
            report!(
                "fan-out view {}: column {} did not produce a list",
                view.view_id,
                view.source_column
            )
        })?;
        let elements = lists
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                report!(
                    "fan-out view {}: the unnested elements are not a struct",
                    view.view_id
                )
            })?;
        let element_arrays: Vec<arrow::array::ArrayRef> = view
            .element_fields
            .iter()
            .map(|(name, _)| {
                elements.column_by_name(name).cloned().ok_or_else(|| {
                    report!(
                        "fan-out view {}: element field {name} missing from the unnested struct",
                        view.view_id
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let key_columns: Vec<arrow::array::ArrayRef> = view
            .source
            .primary_keys
            .iter()
            .map(|key| column(key))
            .collect::<Result<Vec<_>>>()?;
        let payload_columns: Vec<arrow::array::ArrayRef> = view
            .payload_columns
            .iter()
            .map(|name| column(name))
            .collect::<Result<Vec<_>>>()?;
        for row in 0..batch.num_rows() {
            if lists.is_null(row) {
                continue;
            }
            let parent_key: Vec<ScalarValue> = key_columns
                .iter()
                .map(|array| ScalarValue::try_from_array(array, row))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let payload: Vec<ScalarValue> = payload_columns
                .iter()
                .map(|array| ScalarValue::try_from_array(array, row))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let offsets = lists.offsets();
            let range = offsets[row] as usize..offsets[row + 1] as usize;
            for (pos, elem) in range.enumerate() {
                let mut values = parent_key.clone();
                values.push(ScalarValue::Int64(Some(pos as i64)));
                values.extend(payload.iter().cloned());
                for array in &element_arrays {
                    values.push(ScalarValue::try_from_array(array, elem)?);
                }
                children.insert(fanout_child_key(&parent_key, pos as i64), values);
            }
        }
    }
    Ok(children)
}

/// Build the MV batch for diff rows: `values` aligned to
/// [`fanout_value_columns`], plus the row kind and epoch columns.
fn fanout_batch(
    schema: &SchemaRef,
    rows: &[(Vec<ScalarValue>, &'static str)],
    epoch: i64,
) -> Result<RecordBatch> {
    let value_columns = schema.fields().len() - 2;
    let mut arrays: Vec<arrow::array::ArrayRef> =
        Vec::with_capacity(schema.fields().len());
    for index in 0..value_columns {
        let values: Vec<ScalarValue> =
            rows.iter().map(|(row, _)| row[index].clone()).collect();
        arrays.push(ScalarValue::iter_to_array(values)?);
    }
    arrays.push(Arc::new(StringArray::from(
        rows.iter().map(|(_, kind)| *kind).collect::<Vec<_>>(),
    )));
    arrays.push(Arc::new(arrow::array::Int64Array::from(vec![
        epoch;
        rows.len()
    ])));
    Ok(RecordBatch::try_new(schema.clone(), arrays)?)
}

impl IvmRuntime {
    /// Persist a fan-out view spec (idempotent).
    pub async fn register_fanout_view(&self, view: &FanOutView) -> Result<()> {
        self.register_state_tables(&view.view_id, &[(StateRole::Mv, &view.mv)])
            .await?;
        let spec = serde_json::to_value(view.to_spec())?;
        self.metadata.upsert_view(&view.view_id, &spec).await
    }

    /// Refresh a fan-out view from the changed parents in the source window.
    pub async fn refresh_fanout(&self, view: &FanOutView) -> Result<Option<i64>> {
        self.register_fanout_view(view).await?;
        validate_fanout_view(view).await?;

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

        let context = refresh_session();
        let delta =
            self.groups_table_frame(&context, &view.source, window.added_files)?;
        let key_exprs = view
            .source
            .primary_keys
            .iter()
            .map(|column| col(column.as_str()))
            .collect::<Vec<_>>();
        // Every changed parent key, including parents this window deleted
        // or filtered out: their children must be retracted.
        let affected = delta.clone().select(key_exprs.clone())?.distinct()?;

        let mut passing = filter_deletes(delta, change_column(&view.source))?;
        if let Some(filter) = &view.filter {
            passing =
                passing.filter(parse_filter(&context, &view.source.schema, filter)?)?;
        }
        let new_children = decode_fanout_children(&context, view, passing).await?;

        // The children the MV already holds for the affected parents, read
        // through the keyed lookup (bucket-pruned point probes by parent
        // key). Rows already written at this epoch belong to a crashed
        // attempt of this same refresh and are not retracted again.
        let old_frame = self
            .lookup_source_by_join_keys_null_safe(
                &context,
                &view.mv,
                affected,
                &view.source.primary_keys,
                &view.source.primary_keys,
                true,
            )
            .await?;
        let schema = fanout_mv_schema_for(
            &view.source.schema,
            &view.source.primary_keys,
            &view.payload_columns,
            &view.element_fields,
        )?;
        let value_columns = fanout_value_columns(view);
        let mut old_children: HashMap<String, Vec<ScalarValue>> = HashMap::new();
        let mut already: HashMap<String, Vec<ScalarValue>> = HashMap::new();
        for batch in old_frame.collect().await? {
            let arrays: Vec<arrow::array::ArrayRef> = value_columns
                .iter()
                .map(|name| {
                    batch.column_by_name(name).cloned().ok_or_else(|| {
                        report!("fan-out view {}: MV column {name} missing", view.view_id)
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let epochs = batch.column_by_name(IVM_EPOCH_COLUMN).ok_or_else(|| {
                report!("fan-out view {}: MV epoch column missing", view.view_id)
            })?;
            for row in 0..batch.num_rows() {
                let values: Vec<ScalarValue> = arrays
                    .iter()
                    .map(|array| ScalarValue::try_from_array(array, row))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let parent_key = &values[..view.source.primary_keys.len()];
                let pos = i64::try_from(values[view.source.primary_keys.len()].clone())?;
                let key = fanout_child_key(parent_key, pos);
                let written_epoch =
                    i64::try_from(ScalarValue::try_from_array(epochs, row)?)?;
                if written_epoch == epoch {
                    already.insert(key, values);
                } else {
                    old_children.insert(key, values);
                }
            }
        }

        let mut rows: Vec<(String, Vec<ScalarValue>, &'static str)> = Vec::new();
        for (key, values) in &old_children {
            if new_children.get(key) != Some(values) {
                rows.push((key.clone(), values.clone(), "delete"));
            }
        }
        for (key, values) in &new_children {
            if old_children.get(key) != Some(values) && already.get(key) != Some(values) {
                rows.push((key.clone(), values.clone(), "insert"));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.2.cmp(b.2)));
        let mut commit_ids = Vec::new();
        if !rows.is_empty() {
            let diff: Vec<(Vec<ScalarValue>, &'static str)> = rows
                .into_iter()
                .map(|(_, values, kind)| (values, kind))
                .collect();
            let batch = fanout_batch(&schema, &diff, epoch)?;
            let frame = dataframe(&context, vec![batch], &schema)?;
            let mut sort_exprs = refresh_order_columns(
                &view.mv,
                &view
                    .source
                    .primary_keys
                    .iter()
                    .cloned()
                    .chain(std::iter::once(IVM_FANOUT_POS_COLUMN.to_string()))
                    .collect::<Vec<_>>(),
            )
            .iter()
            .map(|key| column_expr(key))
            .collect::<Vec<_>>();
            sort_exprs.push(column_expr(IVM_ROW_KINDS_COLUMN));
            commit_ids.extend(
                append_dataframe(&view.mv, &self.client, frame.sort_by(sort_exprs)?)
                    .await?
                    .commit_ids,
            );
        }

        let mv_versions = output_partition_versions(&self.client, &view.mv).await?;
        self.mark_epoch_committed(&record, &mv_versions, &commit_ids)
            .await?;
        self.advance_cursors(&view.view_id, window.cursors).await?;
        Ok(Some(epoch))
    }

    /// Rebuild a fan-out view from the full current source state.
    pub async fn rebuild_fanout(&self, view: &FanOutView) -> Result<i64> {
        self.register_fanout_view(view).await?;
        validate_fanout_view(view).await?;

        self.metadata
            .set_view_status(&view.view_id, "rebuilding")
            .await?;
        let generation = self.metadata.bump_generation(&view.view_id).await?;
        self.metadata.delete_cursors(&view.view_id).await?;
        view.mv.truncate(&self.client).await?;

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
        let mut passing = filter_deletes(
            self.groups_table_frame(&context, &view.source, baseline.groups.clone())?,
            change_column(&view.source),
        )?;
        if let Some(filter) = &view.filter {
            passing =
                passing.filter(parse_filter(&context, &view.source.schema, filter)?)?;
        }
        let children = decode_fanout_children(&context, view, passing).await?;
        if !children.is_empty() {
            let schema = fanout_mv_schema_for(
                &view.source.schema,
                &view.source.primary_keys,
                &view.payload_columns,
                &view.element_fields,
            )?;
            let rows: Vec<(Vec<ScalarValue>, &'static str)> = children
                .into_values()
                .map(|values| (values, "insert"))
                .collect();
            let batch = fanout_batch(&schema, &rows, epoch)?;
            let frame = dataframe(&context, vec![batch], &schema)?;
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
}
