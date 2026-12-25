// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Keyed state layout for join sources.
//!
//! A join source can be keyed by a row identity that is different from its
//! join key.  The side state table therefore stores the source row under the
//! join keys plus the source primary keys.  When every join key is a plain
//! payload column, those natural columns are the primary-key and bucket
//! prefix.  Otherwise (computed keys, a differently shaped key, or a
//! range-partitioned key) the state stores a canonical `arrow::Row` encoding
//! of the join key as a hidden binary bucket column.
//!
//! The caller decides whether a side state is needed.  When the source
//! primary key already equals the join key (and the join key is unique), the
//! source itself is the keyed state and no duplicate table is created.
//!
//! The join refresh wiring is the next step; the schema and encoder are kept
//! here so the same layout is used by both inner and lookup joins.
#![allow(dead_code)]

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BinaryArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result as DataFusionResult};

use super::{GroupKeyRowEncoder, IVM_EPOCH_COLUMN, IVM_ROW_KINDS_COLUMN};
use crate::table::IvmTable;

/// Hidden binary key encoding the source join keys with `arrow::Row`.
pub(crate) const IVM_JOIN_KEY_COLUMN: &str = "__ivm_join_key";

/// How a join side state keys its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinSideStateLayout {
    /// Store the join keys as one `arrow::Row`-encoded binary bucket key.
    Binary,
    /// Use the natural join-key columns as the primary-key prefix and bucket
    /// columns.  The keys are already part of the payload, so this avoids a
    /// second, poorly-compressed copy of every key.
    Natural,
}

/// Whether a side state can use the natural join keys instead of the hidden
/// binary key.
///
/// The natural layout needs every join key to be a plain payload column.  A
/// computed key would have to be materialized as an extra state column, and a
/// range-partitioned join key would put the same column into both the range
/// layout and the hash prefix; both keep the binary layout.
pub(crate) fn natural_join_state_eligible(
    source: &IvmTable,
    join_keys: &[String],
    key_exprs: &[String],
) -> bool {
    if join_keys.is_empty() || source.primary_keys.is_empty() {
        return false;
    }
    if key_exprs.iter().any(|expr| !expr.is_empty()) {
        return false;
    }
    join_keys.iter().all(|key| {
        source.schema.field_with_name(key).is_ok()
            && !source.range_partition_columns.contains(key)
    })
}

/// Build the state schema of one join source.
///
/// The state keeps the source columns.  The binary layout additionally adds
/// the hidden join key; the natural layout stores the key columns in place.
/// The source CDC column (when present) and epoch stay part of the table.
pub(crate) fn join_side_state_schema_for(
    source: &IvmTable,
    join_keys: &[String],
    layout: JoinSideStateLayout,
) -> DataFusionResult<SchemaRef> {
    if join_keys.is_empty() {
        return Err(DataFusionError::Execution(
            "join side state needs at least one join key".to_string(),
        ));
    }
    if source.schema.field_with_name(IVM_JOIN_KEY_COLUMN).is_ok() {
        return Err(DataFusionError::Execution(format!(
            "source {} already has a {} column",
            source.table_name, IVM_JOIN_KEY_COLUMN
        )));
    }
    let mut fields = source
        .schema
        .fields()
        .iter()
        .map(|field| Arc::new(field.as_ref().clone()))
        .collect::<Vec<_>>();
    let source_cdc_present = source
        .cdc_column
        .as_ref()
        .is_some_and(|column| source.schema.field_with_name(column).is_ok());
    if !source_cdc_present && source.schema.field_with_name(IVM_ROW_KINDS_COLUMN).is_err()
    {
        fields.push(Arc::new(Field::new(
            IVM_ROW_KINDS_COLUMN,
            DataType::Utf8,
            false,
        )));
    }
    if layout == JoinSideStateLayout::Binary {
        fields.push(Arc::new(Field::new(
            IVM_JOIN_KEY_COLUMN,
            DataType::Binary,
            false,
        )));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// Primary keys of a side state table.
///
/// The binary layout starts with the encoded join key; the natural layout
/// starts with the join-key columns.  Both append the source row identity.  A
/// source range partition column that is also a join key is added as a raw
/// binary-layout key so the state can be range-partitioned by it and the
/// lookup contribution (which carries the join key) can prune partitions.
pub(crate) fn join_side_state_primary_keys(
    source: &IvmTable,
    join_keys: &[String],
    layout: JoinSideStateLayout,
) -> Vec<String> {
    if layout == JoinSideStateLayout::Natural {
        let mut keys = join_keys.to_vec();
        for key in &source.primary_keys {
            if !keys.contains(key) {
                keys.push(key.clone());
            }
        }
        return keys;
    }
    let mut keys = vec![IVM_JOIN_KEY_COLUMN.to_string()];
    keys.extend(source.primary_keys.iter().cloned());
    for column in &source.range_partition_columns {
        if join_keys.contains(column) && !keys.contains(column) {
            keys.push(column.clone());
        }
    }
    keys
}

/// Whether a side needs an auxiliary state table.
///
/// A unique source keyed exactly by its join key is already a keyed lookup
/// table, so the source itself is the state.
pub(crate) fn join_side_needs_state(source: &IvmTable, join_keys: &[String]) -> bool {
    if source.primary_keys.is_empty() {
        return false;
    }
    let mut source_keys = source.primary_keys.clone();
    let mut join_keys = join_keys.to_vec();
    source_keys.sort();
    join_keys.sort();
    source_keys != join_keys
}

/// Whether the join keys form a plain prefix of the source primary key.
///
/// Such a source is already sorted/bucketed by the join key: a keyed lookup
/// can probe its own PK locator by the prefix columns without a duplicate
/// side-state table.  This mirrors the multi-join plain-PK-prefix rule and
/// keeps large fact sources (for example `lineitem` joined on `l_orderkey`)
/// from being copied into a state table at bootstrap.
pub(crate) fn join_keys_form_pk_prefix(source: &IvmTable, join_keys: &[String]) -> bool {
    !join_keys.is_empty()
        && join_keys.len() <= source.primary_keys.len()
        && join_keys
            .iter()
            .zip(&source.primary_keys)
            .all(|(key, primary)| key == primary)
        && join_keys
            .iter()
            .all(|key| !source.range_partition_columns.contains(key))
}

/// Whether the join keys cover every source primary-key column, regardless of
/// declaration order.  A full key set identifies at most one source row, so
/// the source itself can answer the lookup even when the join reorders its
/// columns.
pub(crate) fn join_keys_cover_primary_key(
    source: &IvmTable,
    join_keys: &[String],
) -> bool {
    !join_keys.is_empty()
        && join_keys.len() == source.primary_keys.len()
        && join_keys
            .iter()
            .all(|key| source.primary_keys.contains(key))
}

/// How a join side can be probed by its join keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinSideAccess {
    /// Join keys are the full source primary key in primary-key order: the
    /// source's own ordered PK locator can serve the lookup.
    FullPkLocator,
    /// Join keys cover the full primary key in another order: the source is
    /// still the keyed table, but the ordered PK locator falls back to the
    /// reader path.
    FullKeyCoverage,
    /// Join keys are a strict prefix of the primary key: the source reader
    /// answers a multi-match prefix probe; no side-state copy is needed.
    PrefixProbe,
    /// The source has no primary key; the reader scans it directly.
    SourceScan,
    /// The side needs a materialized side-state table (arbitrary/computed
    /// keys or null-safe matching).
    SideState,
}

impl JoinSideAccess {
    pub(crate) fn needs_state(self) -> bool {
        matches!(self, Self::SideState)
    }
}

/// Derive the one access strategy for a join side.  Refresh, rebuild and the
/// lookup helpers all consult this so they agree about which representation
/// exists at probe time.
pub(crate) fn join_side_access(
    source: &IvmTable,
    join_keys: &[String],
    key_exprs_empty: bool,
    null_safe: bool,
) -> JoinSideAccess {
    if join_keys.is_empty() {
        return JoinSideAccess::SideState;
    }
    if source.primary_keys.is_empty() {
        return JoinSideAccess::SourceScan;
    }
    if !null_safe && key_exprs_empty {
        if join_keys_form_pk_prefix(source, join_keys) {
            if join_keys.len() == source.primary_keys.len() {
                JoinSideAccess::FullPkLocator
            } else {
                JoinSideAccess::PrefixProbe
            }
        } else if join_keys_cover_primary_key(source, join_keys) {
            JoinSideAccess::FullKeyCoverage
        } else {
            JoinSideAccess::SideState
        }
    } else {
        JoinSideAccess::SideState
    }
}

/// Encoder for the hidden join-key column.
pub(crate) struct JoinKeyEncoder {
    keys: Vec<String>,
    kind_column: Option<String>,
    payload_schema: SchemaRef,
    encoder: GroupKeyRowEncoder,
}

impl JoinKeyEncoder {
    pub(crate) fn new(source: &IvmTable, join_keys: &[String]) -> DataFusionResult<Self> {
        Self::new_with_schema(source, &source.schema, join_keys)
    }

    /// Build an encoder over the schema carrying the (possibly computed) key
    /// columns.  The side-state payload still uses the source schema; only the
    /// hidden key is computed from this frame.
    pub(crate) fn new_with_schema(
        source: &IvmTable,
        schema: &Schema,
        join_keys: &[String],
    ) -> DataFusionResult<Self> {
        let encoder = GroupKeyRowEncoder::new(schema, join_keys)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        Ok(Self {
            keys: join_keys.to_vec(),
            kind_column: join_side_state_cdc_column(source),
            payload_schema: source.schema.clone(),
            encoder,
        })
    }

    /// Encode the join key from already-projected key arrays.
    pub(crate) fn encode_columns(
        &self,
        columns: &[ArrayRef],
    ) -> DataFusionResult<ArrayRef> {
        Ok(Arc::new(self.encoder.encode_columns(columns).map_err(
            |error| DataFusionError::Execution(error.to_string()),
        )?))
    }

    /// Append only the hidden key to a contribution batch.  Unlike the state
    /// payload, a join-key probe does not carry the source columns.
    pub(crate) fn encode_key_only(
        &self,
        batch: &RecordBatch,
    ) -> DataFusionResult<RecordBatch> {
        let columns = self
            .keys
            .iter()
            .map(|key| {
                batch.column_by_name(key).cloned().ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "join key {key} is missing from the contribution"
                    ))
                })
            })
            .collect::<DataFusionResult<Vec<ArrayRef>>>()?;
        let encoded = self
            .encoder
            .encode_columns(&columns)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        let mut fields = batch
            .schema()
            .fields()
            .iter()
            .map(|field| Arc::new(field.as_ref().clone()))
            .collect::<Vec<_>>();
        fields.push(Arc::new(Field::new(
            IVM_JOIN_KEY_COLUMN,
            DataType::Binary,
            false,
        )));
        let mut output = batch.columns().to_vec();
        output.push(Arc::new(encoded));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), output)
            .map_err(|error| DataFusionError::Execution(error.to_string()))
    }

    /// Append the encoded join key to a source batch.
    pub(crate) fn encode_batch(
        &self,
        batch: &RecordBatch,
    ) -> DataFusionResult<RecordBatch> {
        let columns = self
            .keys
            .iter()
            .map(|key| {
                batch.column_by_name(key).cloned().ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "join key {key} is missing from the batch"
                    ))
                })
            })
            .collect::<DataFusionResult<Vec<ArrayRef>>>()?;
        let encoded = self
            .encoder
            .encode_columns(&columns)
            .map_err(|error| DataFusionError::Execution(error.to_string()))?;
        // The side-state payload is exactly the source schema.  A computed
        // join-key expression may have been materialized on the frame, so
        // select the payload by source column name instead of forwarding all
        // batch columns.
        let mut fields = self
            .payload_schema
            .fields()
            .iter()
            .map(|field| Arc::new(field.as_ref().clone()))
            .collect::<Vec<_>>();
        let mut output = self
            .payload_schema
            .fields()
            .iter()
            .map(|field| {
                batch.column_by_name(field.name()).cloned().ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "join side payload column {} is missing",
                        field.name()
                    ))
                })
            })
            .collect::<DataFusionResult<Vec<ArrayRef>>>()?;
        if let Some(kind_column) = &self.kind_column
            && self.payload_schema.field_with_name(kind_column).is_err()
        {
            fields.push(Arc::new(Field::new(
                kind_column.clone(),
                DataType::Utf8,
                false,
            )));
            output.push(Arc::new(StringArray::from_iter_values(
                std::iter::repeat_n("insert", batch.num_rows()),
            )));
        }
        fields.push(Arc::new(Field::new(
            IVM_JOIN_KEY_COLUMN,
            DataType::Binary,
            false,
        )));
        output.push(Arc::new(encoded));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), output)
            .map_err(|error| DataFusionError::Execution(error.to_string()))
    }
}

/// The CDC column of a side state table, if the source has one.
pub(crate) fn join_side_state_cdc_column(source: &IvmTable) -> Option<String> {
    let actual = |name: &str| {
        source
            .schema
            .fields()
            .iter()
            .find(|field| field.name().eq_ignore_ascii_case(name))
            .map(|field| field.name().clone())
    };
    source
        .cdc_column
        .as_deref()
        .and_then(actual)
        .or_else(|| actual(IVM_ROW_KINDS_COLUMN))
        .or_else(|| Some(IVM_ROW_KINDS_COLUMN.to_string()))
}

/// The epoch column is optional on a source but always present on a join
/// state snapshot.  A source without one is treated as epoch zero.
pub(crate) fn join_side_state_epoch_column(source: &IvmTable) -> Option<String> {
    source
        .schema
        .field_with_name(IVM_EPOCH_COLUMN)
        .ok()
        .map(|_| IVM_EPOCH_COLUMN.to_string())
}

/// Extract the binary join key from a side state or encoded batch.
pub(crate) fn join_key_array(batch: &RecordBatch) -> DataFusionResult<&BinaryArray> {
    batch
        .column_by_name(IVM_JOIN_KEY_COLUMN)
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "batch has no {IVM_JOIN_KEY_COLUMN} column"
            ))
        })?
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(format!("{IVM_JOIN_KEY_COLUMN} is not binary"))
        })
}

/// Materialize computed join-key expressions under their join-key names.
pub(crate) fn materialize_join_keys(
    context: &datafusion::prelude::SessionContext,
    frame: datafusion::prelude::DataFrame,
    exprs: &[String],
    join_keys: &[String],
) -> crate::error::Result<datafusion::prelude::DataFrame> {
    let mut frame = frame;
    for (index, key) in join_keys.iter().enumerate() {
        if let Some(expr) = exprs.get(index).filter(|expr| !expr.is_empty()) {
            let expression = context.state().create_logical_expr(expr, frame.schema())?;
            frame = frame.with_column(key.as_str(), expression)?;
        }
    }
    Ok(frame)
}

impl super::IvmRuntime {
    /// Create or reuse one side's keyed state table and register it under the
    /// view.  The source itself is used when its primary key already equals
    /// the join key.
    pub(crate) async fn ensure_join_side_state(
        &self,
        view_id: &str,
        source: &IvmTable,
        join_keys: &[String],
        role: crate::metadata::StateRole,
    ) -> crate::error::Result<Option<IvmTable>> {
        self.ensure_join_side_state_with_force(
            view_id, source, join_keys, role, false, false,
        )
        .await
    }

    /// Like [`Self::ensure_join_side_state`], but also creates a side state
    /// when the source PK already equals the join key.  NULL-safe joins need
    /// this because the direct source lookup deliberately skips NULL keys,
    /// while the binary side-state key preserves them.
    pub(crate) async fn ensure_join_side_state_forced(
        &self,
        view_id: &str,
        source: &IvmTable,
        join_keys: &[String],
        role: crate::metadata::StateRole,
    ) -> crate::error::Result<Option<IvmTable>> {
        self.ensure_join_side_state_with_force(
            view_id, source, join_keys, role, true, false,
        )
        .await
    }

    /// Create or reuse a side state keyed by the natural join-key columns.
    pub(crate) async fn ensure_join_side_state_natural(
        &self,
        view_id: &str,
        source: &IvmTable,
        join_keys: &[String],
        role: crate::metadata::StateRole,
        force: bool,
    ) -> crate::error::Result<Option<IvmTable>> {
        self.ensure_join_side_state_with_force(
            view_id, source, join_keys, role, force, true,
        )
        .await
    }

    /// Ensure a side state, forcing the auxiliary table for NULL-safe joins.
    pub(crate) async fn ensure_join_side_state_for_view(
        &self,
        view_id: &str,
        source: &IvmTable,
        join_keys: &[String],
        role: crate::metadata::StateRole,
        null_safe: bool,
        natural: bool,
    ) -> crate::error::Result<Option<IvmTable>> {
        if natural {
            return self
                .ensure_join_side_state_with_force(
                    view_id, source, join_keys, role, null_safe, true,
                )
                .await;
        }
        if null_safe {
            self.ensure_join_side_state_forced(view_id, source, join_keys, role)
                .await
        } else {
            self.ensure_join_side_state(view_id, source, join_keys, role)
                .await
        }
    }

    /// Ensure the representation selected by `access` exists: direct source
    /// locators need no state, while `SideState` always gets a materialized
    /// side table even when the source primary key happens to match the join
    /// key set (for example a NULL-safe or computed-key join).
    pub(crate) async fn ensure_join_side_state_for_access(
        &self,
        view_id: &str,
        source: &IvmTable,
        join_keys: &[String],
        role: crate::metadata::StateRole,
        access: JoinSideAccess,
        natural: bool,
    ) -> crate::error::Result<Option<IvmTable>> {
        if !access.needs_state() {
            return Ok(None);
        }
        self.ensure_join_side_state_with_force(
            view_id, source, join_keys, role, true, natural,
        )
        .await
    }

    async fn ensure_join_side_state_with_force(
        &self,
        view_id: &str,
        source: &IvmTable,
        join_keys: &[String],
        role: crate::metadata::StateRole,
        force: bool,
        natural: bool,
    ) -> crate::error::Result<Option<IvmTable>> {
        if !force && !join_side_needs_state(source, join_keys) {
            return Ok(None);
        }
        // A natural state is only valid when every join key is a plain,
        // non-partitioning payload column; otherwise keep the binary layout.
        let natural = natural && natural_join_state_eligible(source, join_keys, &[]);
        let layout = if natural {
            JoinSideStateLayout::Natural
        } else {
            JoinSideStateLayout::Binary
        };
        let schema = join_side_state_schema_for(source, join_keys, layout)?;
        let primary_keys = join_side_state_primary_keys(source, join_keys, layout);
        if let Some(existing) = self.metadata().get_state(view_id, role).await? {
            let table = self.open_table_by_id(&existing.table_id).await?;
            if table.matches_state_layout(&schema, &primary_keys, &source.hash_bucket_num)
            {
                return Ok(Some(table));
            }
            // A projected state (or a changed source shape) replaces the old
            // auxiliary table.  The old table is not an MV, so dropping it is
            // safe.
            self.metadata().unregister_state(view_id, role).await?;
            let _ = self
                .client
                .drop_table(&table.table_name, &table.namespace)
                .await;
        }
        let suffix = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let mut options = crate::table::IvmTableOptions::new(
            format!("{}__ivm_join_state_{suffix}", source.table_name),
            format!("{}__ivm_join_state_{suffix}", source.table_path),
            schema,
        )
        .with_namespace(source.namespace.clone())
        .with_primary_keys(primary_keys.clone())
        .with_bucket_columns(if natural {
            join_keys.to_vec()
        } else {
            vec![IVM_JOIN_KEY_COLUMN.to_string()]
        })
        .with_file_format(crate::table::keyed_state_file_format());
        let range_partitions =
            crate::table::state_range_partition_columns(source, &primary_keys);
        if !range_partitions.is_empty() {
            options = options.with_range_partition_columns(range_partitions);
        }
        // Side states are bucketed by the join key, so their row count follows
        // this source, not the output view. Keep the source bucket layout so a
        // large source keeps bucket pruning and a small dimension is not split
        // into the target's (possibly 64) bucket files.
        options.hash_bucket_num = source.hash_bucket_num.clone();
        if let Some(cdc) = join_side_state_cdc_column(source) {
            options = options.with_cdc_column(cdc);
        }
        let state = self.create_table(options).await?;
        self.metadata()
            .register_state(view_id, role, &state)
            .await?;
        Ok(Some(state))
    }

    /// Replace a side state with the current logical source rows.  The binary
    /// layout encodes the hidden `arrow::Row` join key; the natural layout
    /// writes the key columns already present in the source.
    pub(crate) async fn sync_join_side_state(
        &self,
        source: &IvmTable,
        state: &IvmTable,
        join_keys: &[String],
        key_exprs: &[String],
    ) -> crate::error::Result<Vec<String>> {
        use futures::StreamExt;
        let context = super::refresh_session();
        if state.schema.field_with_name(IVM_JOIN_KEY_COLUMN).is_err() {
            // Natural layout: the join keys are already payload columns, and
            // the state primary key starts with them.
            let mut frame = self.current_table_frame(&context, source)?;
            if let Some(kind) = join_side_state_cdc_column(source)
                && state.schema.field_with_name(&kind).is_ok()
                && frame.schema().field_with_name(None, &kind).is_err()
            {
                frame = frame
                    .with_column(kind.as_str(), datafusion::prelude::lit("insert"))?;
            }
            state.truncate(&self.client).await?;
            let stream = frame.execute_stream().await?;
            return state.append_stream(&self.client, stream).await;
        }
        let frame = materialize_join_keys(
            &context,
            self.current_table_frame(&context, source)?,
            key_exprs,
            join_keys,
        )?;
        let encoder = std::sync::Arc::new(JoinKeyEncoder::new_with_schema(
            source,
            frame.schema().as_arrow(),
            join_keys,
        )?);
        state.truncate(&self.client).await?;
        let stream = frame.execute_stream().await?.map(move |batch| {
            let batch = batch?;
            encoder.encode_batch(&batch).map_err(|error| {
                datafusion::error::DataFusionError::Execution(format!("{error:?}"))
            })
        });
        state.append_stream(&self.client, Box::pin(stream)).await
    }
}

impl super::IvmRuntime {
    /// Warm the source's persistent primary-key lookup index for a join side
    /// state that was just created from the full source.  The next window's
    /// delta update reads the before image by source primary key; building
    /// that index during the cold/sync window keeps steady-state refreshes
    /// from paying the full file-index construction cost.
    pub(crate) async fn warm_join_side_source_index(
        &self,
        source: &IvmTable,
        window: &super::SourceWindow,
    ) -> crate::error::Result<()> {
        if window.added_files.is_empty() || source.primary_keys.is_empty() {
            return Ok(());
        }
        let context = super::refresh_session();
        let delta =
            self.groups_table_frame(&context, source, window.added_files.clone())?;
        let pk_exprs = source
            .primary_keys
            .iter()
            .map(|key| datafusion::prelude::col(key.as_str()))
            .collect::<Vec<_>>();
        let contribution = delta.select(pk_exprs)?.distinct()?;
        // Execute the lookup now: constructing the lazy frame only plans it
        // and leaves the per-file primary-key indexes to be built by the
        // first warm refresh instead of the cold one.
        let before = self
            .lookup_source_before_by_pks(&context, source, window, contribution)
            .await?;
        let _ = before.collect().await?;
        Ok(())
    }

    /// Incrementally replace a side state from one source window.
    ///
    /// The source row identity is stable while its join key can change.  The
    /// old side row is therefore found by the source primary keys, marked as a
    /// delete under its old key, and the window rows are appended under their
    /// new keys.  Keeping both operations in the state table's CDC
    /// log makes the read side a normal merge-on-read keyed table.
    pub(crate) async fn apply_join_side_delta(
        &self,
        source: &IvmTable,
        state: &IvmTable,
        window: &super::SourceWindow,
        join_keys: &[String],
        key_exprs: &[String],
    ) -> crate::error::Result<Vec<String>> {
        use futures::StreamExt;
        if window.added_files.is_empty() {
            return Ok(Vec::new());
        }
        let natural = state.schema.field_with_name(IVM_JOIN_KEY_COLUMN).is_err();
        let context = super::refresh_session();
        let mut delta =
            self.groups_table_frame(&context, source, window.added_files.clone())?;
        if !natural {
            delta = materialize_join_keys(&context, delta, key_exprs, join_keys)?;
        }
        let kind = join_side_state_cdc_column(source)
            .ok_or_else(|| rootcause::report!("join side state has no change column"))?;
        if natural && delta.schema().field_with_name(None, &kind).is_err() {
            delta =
                delta.with_column(kind.as_str(), datafusion::prelude::lit("insert"))?;
        }
        let encoder = if natural {
            None
        } else {
            Some(std::sync::Arc::new(JoinKeyEncoder::new_with_schema(
                source,
                delta.schema().as_arrow(),
                join_keys,
            )?))
        };

        // Read the before image from the source through the generic PK lookup
        // plan.  The source primary key is the lookup key; the plan handles
        // single/composite keys, bucket routing and the reader's PK index.
        let pk_names = source
            .primary_keys
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        if pk_names.is_empty() {
            return Err(rootcause::report!("join side state needs a keyed source"));
        }
        let pk_exprs = pk_names
            .iter()
            .map(|key| datafusion::prelude::col(*key))
            .collect::<Vec<_>>();
        let contribution = delta.clone().select(pk_exprs)?.distinct()?;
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
        let before_groups = source
            .before_window_groups(&self.client, &window.before_versions)
            .await?;
        let groups = super::keyed_plan::groups_by_bucket(before_groups, bucket_count);
        let provider = super::keyed_plan::IvmLookupTable::columns(
            contribution,
            source.clone(),
            groups,
            pk_names.iter().map(|key| key.to_string()).collect(),
            pk_names.iter().map(|key| key.to_string()).collect(),
            bucket_count,
            route_columns,
            true,
        )
        // The source may be an internal view whose row identity is a NULL
        // group key; the before image must match it.
        .with_null_safe(true);
        let before = provider.into_dataframe(&context).await?;
        let before_schema = before.schema().clone();
        let projections = source
            .schema
            .fields()
            .iter()
            .map(|field| {
                let prefixed = format!(
                    "{}{}",
                    super::keyed_plan::IVM_STATE_COLUMN_PREFIX,
                    field.name()
                );
                let actual = before_schema
                    .fields()
                    .iter()
                    .find(|candidate| {
                        candidate.name() == &prefixed
                            || candidate.name().eq_ignore_ascii_case(&prefixed)
                    })
                    .map(|candidate| candidate.name().clone())
                    .unwrap_or(prefixed);
                super::column_expr(&actual).alias(field.name())
            })
            .collect::<Vec<_>>();
        let mut old = before.select(projections)?;
        if !natural {
            old = materialize_join_keys(&context, old, key_exprs, join_keys)?;
        } else if old.schema().field_with_name(None, &kind).is_err() {
            old = old.with_column(kind.as_str(), datafusion::prelude::lit("insert"))?;
        }

        let mut streams: Vec<
            std::pin::Pin<
                Box<
                    dyn futures::Stream<Item = datafusion::error::Result<RecordBatch>>
                        + Send,
                >,
            >,
        > = Vec::new();
        let old_stream = old.execute_stream().await?;
        match encoder.as_ref() {
            Some(encoder) => {
                let old_encoder = encoder.clone();
                streams.push(Box::pin(old_stream.map(move |batch| {
                    let batch = batch?;
                    set_change_kind(&old_encoder.encode_batch(&batch)?, &kind, "delete")
                        .map_err(|error| {
                            datafusion::error::DataFusionError::Execution(format!(
                                "{error:?}"
                            ))
                        })
                })));
            }
            None => streams.push(Box::pin(old_stream.map(move |batch| {
                let batch = batch?;
                set_change_kind(&batch, &kind, "delete").map_err(|error| {
                    datafusion::error::DataFusionError::Execution(format!("{error:?}"))
                })
            }))),
        }
        let delta_stream = delta.execute_stream().await?;
        match encoder {
            Some(encoder) => streams.push(Box::pin(delta_stream.map(move |batch| {
                let batch = batch?;
                encoder.encode_batch(&batch).map_err(|error| {
                    datafusion::error::DataFusionError::Execution(format!("{error:?}"))
                })
            }))),
            None => streams.push(Box::pin(delta_stream)),
        }
        let stream = Box::pin(futures::stream::iter(streams).flatten());
        state.append_stream(&self.client, stream).await
    }
}

/// Replace a state change column on a batch (used to turn the source before
/// image into a retraction under its old encoded join key).
fn set_change_kind(
    batch: &RecordBatch,
    column: &str,
    value: &str,
) -> crate::error::Result<RecordBatch> {
    let index = batch.schema().index_of(column)?;
    let mut columns = batch.columns().to_vec();
    columns[index] = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
        value,
        batch.num_rows(),
    )));
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::Field;

    fn source(schema: SchemaRef) -> IvmTable {
        IvmTable {
            table_id: "t".to_string(),
            table_name: "t".to_string(),
            namespace: "default".to_string(),
            domain: "public".to_string(),
            creator: String::new(),
            table_path: "file:///tmp/t".to_string(),
            schema,
            primary_keys: vec!["id".to_string()],
            range_partition_columns: Vec::new(),
            internal_columns: Vec::new(),
            bucket_columns: vec!["id".to_string()],
            hash_bucket_num: "4".to_string(),
            cdc_column: None,
            file_format: crate::PhysicalFormat::Vortex,
            allow_fallback: true,
        }
    }

    #[test]
    fn encodes_multi_column_join_keys_with_arrow_row() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k1", DataType::Utf8, false),
            Field::new("k2", DataType::Int64, false),
        ]));
        let table = source(schema.clone());
        let encoder =
            JoinKeyEncoder::new(&table, &["k1".to_string(), "k2".to_string()]).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "a", "b"])),
                Arc::new(Int64Array::from(vec![7, 7, 7])),
            ],
        )
        .unwrap();
        let encoded = encoder.encode_batch(&batch).unwrap();
        let keys = join_key_array(&encoded).unwrap();
        assert_eq!(keys.value(0), keys.value(1));
        assert_ne!(keys.value(0), keys.value(2));
        // Source columns + rowKinds + hidden join key.
        assert_eq!(encoded.num_columns(), 5);
    }

    #[test]
    fn skips_side_state_when_pk_is_the_join_key() {
        let table = source(Arc::new(Schema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )])));
        assert!(!join_side_needs_state(&table, &["id".to_string()]));
        assert!(join_side_needs_state(&table, &["other".to_string()]));
        assert_eq!(
            join_side_state_primary_keys(
                &table,
                &["id".to_string()],
                JoinSideStateLayout::Binary
            ),
            vec![IVM_JOIN_KEY_COLUMN.to_string(), "id".to_string()]
        );
    }

    #[test]
    fn classifies_join_side_access_by_key_coverage_and_order() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("order_key", DataType::Int64, false),
            Field::new("line_no", DataType::Int32, false),
            Field::new("payload", DataType::Int64, false),
        ]));
        let mut table = source(schema);
        table.primary_keys = vec!["order_key".to_string(), "line_no".to_string()];
        let ordered = vec!["order_key".to_string(), "line_no".to_string()];
        let permuted = vec!["line_no".to_string(), "order_key".to_string()];
        let prefix = vec!["order_key".to_string()];
        assert_eq!(
            join_side_access(&table, &ordered, true, false),
            JoinSideAccess::FullPkLocator
        );
        assert_eq!(
            join_side_access(&table, &permuted, true, false),
            JoinSideAccess::FullKeyCoverage
        );
        assert_eq!(
            join_side_access(&table, &prefix, true, false),
            JoinSideAccess::PrefixProbe
        );
        assert_eq!(
            join_side_access(&table, &ordered, true, true),
            JoinSideAccess::SideState
        );
        assert_eq!(
            join_side_access(&table, &ordered, false, false),
            JoinSideAccess::SideState
        );
        assert_eq!(
            join_side_access(&table, &["payload".to_string()], true, false),
            JoinSideAccess::SideState
        );
        table.primary_keys.clear();
        assert_eq!(
            join_side_access(&table, &prefix, true, false),
            JoinSideAccess::SourceScan
        );
    }

    #[test]
    fn detects_plain_pk_prefix_join_keys() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("order_key", DataType::Int64, false),
            Field::new("line_no", DataType::Int32, false),
            Field::new("payload", DataType::Int64, false),
        ]));
        let mut table = source(schema);
        table.primary_keys = vec!["order_key".to_string(), "line_no".to_string()];
        assert!(join_side_needs_state(&table, &["order_key".to_string()]));
        assert!(join_keys_form_pk_prefix(&table, &["order_key".to_string()]));
        assert!(join_keys_form_pk_prefix(
            &table,
            &["order_key".to_string(), "line_no".to_string()]
        ));
        assert!(!join_keys_form_pk_prefix(&table, &["line_no".to_string()]));
        assert!(!join_keys_form_pk_prefix(&table, &["payload".to_string()]));
        assert!(!join_keys_form_pk_prefix(&table, &[]));
    }

    #[test]
    fn natural_layout_keeps_join_keys_as_the_primary_key_prefix() {
        let table = source(Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("g", DataType::Int64, false),
        ])));
        let layout = JoinSideStateLayout::Natural;
        let schema =
            join_side_state_schema_for(&table, &["g".to_string()], layout).unwrap();
        assert!(schema.field_with_name(IVM_JOIN_KEY_COLUMN).is_err());
        assert_eq!(
            join_side_state_primary_keys(
                &table,
                &["g".to_string()],
                JoinSideStateLayout::Natural
            ),
            vec!["g".to_string(), "id".to_string()]
        );
        assert!(natural_join_state_eligible(&table, &["g".to_string()], &[]));
        assert!(!natural_join_state_eligible(
            &table,
            &["g".to_string()],
            &["g + 1".to_string()]
        ));
        assert!(!natural_join_state_eligible(
            &table,
            &["missing".to_string()],
            &[]
        ));
        let mut partitioned = table;
        partitioned.range_partition_columns = vec!["g".to_string()];
        assert!(!natural_join_state_eligible(
            &partitioned,
            &["g".to_string()],
            &[]
        ));
    }

    #[test]
    fn adds_a_partition_join_key_to_the_side_state_primary_key() {
        let mut table = source(Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("day", DataType::Utf8, false),
        ])));
        table.range_partition_columns = vec!["day".to_string()];
        assert_eq!(
            join_side_state_primary_keys(
                &table,
                &["id".to_string(), "day".to_string()],
                JoinSideStateLayout::Binary
            ),
            vec![
                IVM_JOIN_KEY_COLUMN.to_string(),
                "id".to_string(),
                "day".to_string()
            ]
        );
        assert_eq!(
            join_side_state_primary_keys(
                &table,
                &["id".to_string()],
                JoinSideStateLayout::Binary
            ),
            vec![IVM_JOIN_KEY_COLUMN.to_string(), "id".to_string()]
        );
    }
}
