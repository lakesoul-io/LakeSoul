// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Durable per-column text-index maintenance targets.
//!
//! Text targets live in `public.text_maintenance_queue`, separate from the
//! vector-row `public.maintenance_queue`.  Keeping the legacy queue untouched
//! is what makes a rolling upgrade safe: an older vector worker can keep
//! enqueueing, claiming, and completing its rows while a newer worker operates
//! on text targets.  Each row is keyed by `(table_id, partition_desc,
//! target)` where `target` is `text:<column>`, so one column never blocks or
//! advances another column and never touches vector watermarks.
//!
//! The queue reuses the existing `TEXT_CATCHUP` action bit and the existing
//! owner-only `maintenance_queue_lease_token_seq` fencing allocator.  No new
//! action bits, RBAC masks, or legacy cleanup rules are introduced.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use tokio_postgres::Transaction;

use crate::MetaDataClient;
use crate::error::{LakeSoulMetaDataError, Result};
use crate::index_source::{VectorMetadataRelation, require_vector_metadata_writer};
use crate::maintenance::MaintenanceActions;
use crate::pooled_client::QueryType;

const INITIAL_SOURCE_VERSION: i32 = -1;
const INITIAL_INDEX_EPOCH: i64 = -1;
const MAX_RETRY_DELAY_SECONDS: i32 = 300;
const MAX_TARGET_BYTES: usize = 4096;
/// Keep only the newest receipts in `progress.targets`; configuration identity
/// checks only need recent builds, and receipts otherwise grow with every
/// catch-up version.
const MAX_PROGRESS_RECEIPTS: i64 = 8;

/// Prefix of every per-column text maintenance target.
pub const TEXT_TARGET_PREFIX: &str = "text:";

/// Text maintenance currently uses one epoch sentinel: analyzer/config changes
/// are identified by the recorded target configuration, not by bumping an
/// epoch.  A future proof protocol can advance the stored epoch without
/// changing this queue contract.
pub const TEXT_INDEX_EPOCH: i64 = -1;

/// The only action bit allowed on a text target row.
pub const TEXT_CATCHUP: MaintenanceActions = MaintenanceActions::TEXT_CATCHUP;

/// Build and validate the target key for one text column.
pub fn text_target(column: &str) -> Result<String> {
    validate_text_column(column)?;
    Ok(format!("{TEXT_TARGET_PREFIX}{column}"))
}

/// Validate a target key and return the column it addresses.
pub fn text_column(target: &str) -> Result<&str> {
    let Some(column) = target.strip_prefix(TEXT_TARGET_PREFIX) else {
        return Err(invalid(
            "text maintenance target must start with the text: prefix",
        ));
    };
    validate_text_column(column)?;
    Ok(column)
}

/// Validate a target key without requiring its column to be configured.
pub fn validate_text_target(target: &str) -> Result<()> {
    text_column(target).map(|_| ())
}

fn validate_text_column(column: &str) -> Result<()> {
    if column.is_empty() {
        return Err(invalid("text maintenance column must not be empty"));
    }
    if column.contains('\0') {
        return Err(invalid(
            "text maintenance column must not contain a NUL byte",
        ));
    }
    if TEXT_TARGET_PREFIX.len() + column.len() > MAX_TARGET_BYTES {
        return Err(invalid(
            "text maintenance target must not exceed 4096 bytes",
        ));
    }
    Ok(())
}

fn validate_text_actions(actions: MaintenanceActions) -> Result<()> {
    if actions.bits() != TEXT_CATCHUP.bits()
        || MaintenanceActions::from_bits(actions.bits()).is_none()
    {
        return Err(invalid(
            "text maintenance actions must be exactly TEXT_CATCHUP",
        ));
    }
    Ok(())
}

/// Parse the `text_index_columns` property entries.
///
/// The table property may store the array directly or as a JSON string; both
/// forms are already accepted by the writer path.  Missing or null properties
/// mean that the table has no text index.
fn text_index_entries(properties: &str) -> Result<Vec<Value>> {
    if properties.trim().is_empty() {
        return Ok(Vec::new());
    }
    let value: Value = serde_json::from_str(properties).map_err(|error| {
        invalid(format!("table properties are not valid JSON: {error}"))
    })?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid("table properties must be a JSON object"))?;
    let Some(raw) = object.get("text_index_columns") else {
        return Ok(Vec::new());
    };
    if raw.is_null() {
        return Ok(Vec::new());
    }
    let parsed = match raw {
        Value::String(text) => serde_json::from_str::<Value>(text).map_err(|error| {
            invalid(format!("text_index_columns is not valid JSON: {error}"))
        })?,
        other => other.clone(),
    };
    let entries = parsed
        .as_array()
        .ok_or_else(|| invalid("text_index_columns must be a JSON array"))?;
    entries
        .iter()
        .map(|entry| {
            if !entry.is_object() {
                return Err(invalid("each text_index_columns entry must be an object"));
            }
            let column =
                entry.get("column").and_then(Value::as_str).ok_or_else(|| {
                    invalid("each text_index_columns entry must name a column")
                })?;
            validate_text_column(column)?;
            Ok(entry.clone())
        })
        .collect()
}

/// Configured text columns in property order, without duplicates.
pub fn text_columns_from_properties(properties: &str) -> Result<Vec<String>> {
    let mut columns = Vec::new();
    for entry in text_index_entries(properties)? {
        let column = entry
            .get("column")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("text_index_columns entry is missing its column"))?;
        if !columns.iter().any(|existing| existing == column) {
            columns.push(column.to_string());
        }
    }
    Ok(columns)
}

/// Index-content configuration of one text target, used to detect analyzer or
/// schema changes before publishing a delta against an incompatible index.
///
/// Management/GC knobs deliberately do not participate: changing how segments
/// are collected must not force a rebuild of the indexed text.  The CDC column
/// participates because it changes which rows are visible in a CDC proof.
pub fn text_target_config(
    table: &lakesoul_metadata_proto::entity::TableInfo,
    column: &str,
) -> Result<Option<Value>> {
    validate_text_column(column)?;
    let entries = text_index_entries(&table.properties)?;
    let matching: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry.get("column").and_then(Value::as_str) == Some(column))
        .collect();
    if matching.is_empty() {
        return Ok(None);
    }
    let mut analyzers = Vec::with_capacity(matching.len());
    for entry in matching {
        let object = entry
            .as_object()
            .ok_or_else(|| invalid("each text_index_columns entry must be an object"))?;
        let tokenizer = match object.get("tokenizer") {
            None | Some(Value::Null) => "jieba",
            Some(Value::String(tokenizer)) => tokenizer.as_str(),
            Some(_) => {
                return Err(invalid("text_index_columns tokenizer must be a string"));
            }
        };
        let with_positions = match object.get("with_positions") {
            None | Some(Value::Null) => true,
            Some(Value::Bool(value)) => *value,
            Some(_) => {
                return Err(invalid(
                    "text_index_columns with_positions must be a boolean",
                ));
            }
        };
        let stored = match object.get("stored") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(value)) => *value,
            Some(_) => {
                return Err(invalid("text_index_columns stored must be a boolean"));
            }
        };
        analyzers.push(serde_json::json!({
            "tokenizer": tokenizer,
            "with_positions": with_positions,
            "stored": stored,
        }));
    }
    let properties: Value = if table.properties.trim().is_empty() {
        serde_json::json!({})
    } else {
        serde_json::from_str(&table.properties).map_err(|error| {
            invalid(format!("table properties are not valid JSON: {error}"))
        })?
    };
    let cdc_change_column = properties
        .get("lakesoul_cdc_change_column")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|column| !column.is_empty())
        .map(str::to_string);
    Ok(Some(serde_json::json!({
        "column": column,
        "analyzers": analyzers,
        "cdc_change_column": cdc_change_column,
        "table_schema": table.table_schema,
        "table_schema_arrow_ipc_json_hash": table.table_schema_arrow_ipc_json_hash,
        "partitions": table.partitions,
    })))
}

/// One per-column text maintenance target to coalesce into the text queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextMaintenanceRequest {
    pub table_id: String,
    pub partition_desc: String,
    pub target: String,
    pub desired_source_version: i32,
    pub desired_index_epoch: i64,
    pub actions: MaintenanceActions,
    pub priority: i32,
}

impl TextMaintenanceRequest {
    pub fn new(
        table_id: impl Into<String>,
        partition_desc: impl Into<String>,
        column: &str,
        desired_source_version: i32,
        desired_index_epoch: i64,
        priority: i32,
    ) -> Result<Self> {
        Self::new_for_target(
            table_id,
            partition_desc,
            &text_target(column)?,
            desired_source_version,
            desired_index_epoch,
            TEXT_CATCHUP,
            priority,
        )
    }

    pub fn new_for_target(
        table_id: impl Into<String>,
        partition_desc: impl Into<String>,
        target: &str,
        desired_source_version: i32,
        desired_index_epoch: i64,
        actions: MaintenanceActions,
        priority: i32,
    ) -> Result<Self> {
        let request = Self {
            table_id: table_id.into(),
            partition_desc: partition_desc.into(),
            target: target.to_string(),
            desired_source_version,
            desired_index_epoch,
            actions,
            priority,
        };
        request.validate()?;
        Ok(request)
    }

    fn validate(&self) -> Result<()> {
        if self.table_id.is_empty() {
            return Err(invalid("text maintenance table_id must not be empty"));
        }
        validate_text_target(&self.target)?;
        if self.desired_source_version < INITIAL_SOURCE_VERSION {
            return Err(invalid(
                "desired source version must be at least the initial sentinel -1",
            ));
        }
        if self.desired_index_epoch < INITIAL_INDEX_EPOCH {
            return Err(invalid(
                "desired index epoch must be at least the initial sentinel -1",
            ));
        }
        validate_text_actions(self.actions)
    }
}

/// Fenced execution receipt for one text target row.
#[derive(Clone, Debug, PartialEq)]
pub struct TextMaintenanceClaim {
    pub table_id: String,
    pub partition_desc: String,
    pub target: String,
    pub source_version: i32,
    pub index_epoch: i64,
    pub actions: MaintenanceActions,
    pub priority: i32,
    pub owner: String,
    pub lease_token: i64,
    pub lease_until: DateTime<Utc>,
    pub attempts: i32,
    pub progress: Value,
}

impl TextMaintenanceClaim {
    /// Column addressed by this claim's target.
    pub fn column(&self) -> Result<&str> {
        text_column(&self.target)
    }

    /// Stable key under `progress.targets` for the captured target.
    pub fn target_key(&self) -> String {
        progress_target_key(self.source_version, self.index_epoch)
    }

    /// Progress reported specifically for this captured target, if any.
    pub fn target_progress(&self) -> Option<&Value> {
        self.progress
            .get("targets")?
            .get(self.target_key().as_str())
    }
}

/// Current text queue state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextMaintenanceState {
    Idle,
    Pending,
    Running,
    Backoff,
}

impl TextMaintenanceState {
    fn parse(value: &str) -> Result<Self> {
        match value {
            "idle" => Ok(Self::Idle),
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "backoff" => Ok(Self::Backoff),
            other => Err(invalid(format!(
                "unknown text maintenance queue state {other:?}"
            ))),
        }
    }
}

/// Read-only status of one text target row.
#[derive(Clone, Debug, PartialEq)]
pub struct TextMaintenanceStatus {
    pub table_id: String,
    pub partition_desc: String,
    pub target: String,
    pub desired_source_version: i32,
    pub completed_source_version: i32,
    pub desired_index_epoch: i64,
    pub completed_index_epoch: i64,
    pub requested_actions: MaintenanceActions,
    pub state: TextMaintenanceState,
    pub priority: i32,
    pub lease_owner: Option<String>,
    pub lease_token: i64,
    pub lease_until: Option<DateTime<Utc>>,
    pub attempts: i32,
    pub next_run_at: DateTime<Utc>,
    pub last_error: Option<String>,
    pub progress: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl MetaDataClient {
    /// Ensure a text target row exists and is pending, coalescing desired work
    /// without discarding an existing retry backoff or an active lease.
    ///
    /// Reconcile must call this instead of [`Self::enqueue_text_maintenance`]:
    /// repeated calls during `backoff` or `running` leave `attempts`,
    /// `last_error`, and `next_run_at` untouched.
    pub async fn ensure_text_maintenance(
        &self,
        request: &TextMaintenanceRequest,
    ) -> Result<()> {
        request.validate()?;
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        require_vector_metadata_writer(&transaction, VectorMetadataRelation::TextQueue)
            .await?;
        ensure_text_in_transaction(&transaction, request).await?;
        transaction.commit().await?;
        Ok(())
    }

    /// Explicitly enqueue or refresh a text target.  This resets retry state
    /// for non-running rows, matching the legacy maintenance enqueue contract.
    pub async fn enqueue_text_maintenance(
        &self,
        request: &TextMaintenanceRequest,
    ) -> Result<()> {
        request.validate()?;
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        require_vector_metadata_writer(&transaction, VectorMetadataRelation::TextQueue)
            .await?;
        enqueue_text_in_transaction(&transaction, request).await?;
        transaction.commit().await?;
        Ok(())
    }

    /// Claim due text targets.  Only `TEXT_CATCHUP` rows are eligible; vector
    /// rows and rows of other columns are never touched.
    pub async fn claim_text_maintenance(
        &self,
        owner: &str,
        table_id: Option<&str>,
        limit: usize,
        lease_ttl: Duration,
    ) -> Result<Vec<TextMaintenanceClaim>> {
        if owner.trim().is_empty() {
            return Err(invalid("text maintenance lease owner must not be empty"));
        }
        if limit == 0 || limit > i64::MAX as usize {
            return Err(invalid(
                "text maintenance claim limit must be in 1..=i64::MAX",
            ));
        }
        let ttl_seconds = lease_seconds(lease_ttl)?;
        let limit = limit as i64;
        let actions = TEXT_CATCHUP.bits();
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        require_vector_metadata_writer(&transaction, VectorMetadataRelation::TextQueue)
            .await?;
        let rows = transaction
            .query(
                "with candidates as (\
                    select q.table_id, q.partition_desc, q.target \
                    from public.text_maintenance_queue q \
                    where ((q.state in ('pending', 'backoff') \
                            and q.next_run_at <= pg_catalog.clock_timestamp()) \
                        or (q.state = 'running' and q.lease_until <= pg_catalog.clock_timestamp())) \
                      and q.target like 'text:%' \
                      and ($4::pg_catalog.text is null or q.table_id = $4) \
                      and ($5::integer is null or (q.requested_actions & $5) <> 0) \
                      and exists ( \
                          select 1 from public.table_info ti \
                          where ti.table_id = q.table_id \
                            and lower(coalesce(ti.properties ->> 'index_maintenance', 'deferred')) <> 'off') \
                    order by q.priority desc, \
                        case when q.state = 'running' then q.lease_until else q.next_run_at end, \
                        q.updated_at, q.table_id, q.partition_desc, q.target \
                    for update of q skip locked \
                    limit $1 \
                 ) \
                 update public.text_maintenance_queue as q \
                 set state = 'running', \
                     lease_owner = $2, \
                     lease_token = pg_catalog.nextval('public.maintenance_queue_lease_token_seq'::pg_catalog.regclass), \
                     lease_until = pg_catalog.clock_timestamp() + ($3::double precision * interval '1 second'), \
                     attempts = q.attempts + 1, \
                     updated_at = pg_catalog.clock_timestamp() \
                 from candidates c \
                 where q.table_id = c.table_id \
                   and q.partition_desc = c.partition_desc \
                   and q.target = c.target \
                 returning q.table_id, q.partition_desc, q.target, \
                     q.desired_source_version, q.desired_index_epoch, \
                     (q.requested_actions & coalesce($5::integer, q.requested_actions)), \
                     q.priority, q.lease_owner, q.lease_token, q.lease_until, \
                     q.attempts, q.progress",
                &[
                    &limit,
                    &owner,
                    &ttl_seconds,
                    &table_id,
                    &actions,
                ],
            )
            .await?;
        let claims = rows
            .into_iter()
            .map(|row| {
                let bits: i32 = row.get(5);
                let actions = MaintenanceActions::from_bits(bits).ok_or_else(|| {
                    invalid(format!("invalid text maintenance action mask {bits}"))
                })?;
                validate_text_actions(actions)?;
                Ok(TextMaintenanceClaim {
                    table_id: row.get(0),
                    partition_desc: row.get(1),
                    target: row.get(2),
                    source_version: row.get(3),
                    index_epoch: row.get(4),
                    actions,
                    priority: row.get(6),
                    owner: row.get(7),
                    lease_token: row.get(8),
                    lease_until: row.get(9),
                    attempts: row.get(10),
                    progress: row.get(11),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        transaction.commit().await?;
        Ok(claims)
    }

    /// Validate a text claim inside a publication transaction.
    ///
    /// The row is locked before checking server time, matching the vector
    /// publication fence: a heartbeat or expiry that races the commit either
    /// wins and makes this fail, or waits until this commit has finished.
    pub async fn validate_claim_in_transaction(
        transaction: &Transaction<'_>,
        claim: &TextMaintenanceClaim,
    ) -> Result<bool> {
        require_vector_metadata_writer(transaction, VectorMetadataRelation::TextQueue)
            .await?;
        let row = transaction
            .query_opt(
                "select 1 from public.text_maintenance_queue \
                 where table_id = $1 and partition_desc = $2 and target = $3 \
                   and state = 'running' and lease_owner = $4 and lease_token = $5 \
                 for update",
                &[
                    &claim.table_id,
                    &claim.partition_desc,
                    &claim.target,
                    &claim.owner,
                    &claim.lease_token,
                ],
            )
            .await?;
        if row.is_none() {
            return Ok(false);
        }
        let row = transaction
            .query_one(
                "select lease_until > pg_catalog.clock_timestamp() \
                 from public.text_maintenance_queue \
                 where table_id = $1 and partition_desc = $2 and target = $3",
                &[&claim.table_id, &claim.partition_desc, &claim.target],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Extend a currently valid text claim; a stale or expired claim returns
    /// false and the caller must stop publishing for it.
    pub async fn heartbeat_text_maintenance(
        &self,
        claim: &TextMaintenanceClaim,
        lease_ttl: Duration,
    ) -> Result<bool> {
        let ttl_seconds = lease_seconds(lease_ttl)?;
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        require_vector_metadata_writer(&transaction, VectorMetadataRelation::TextQueue)
            .await?;
        let updated = transaction
            .execute(
                "update public.text_maintenance_queue \
                 set lease_until = greatest(lease_until, pg_catalog.clock_timestamp() + ($6::double precision * interval '1 second')), \
                     updated_at = pg_catalog.clock_timestamp() \
                 where table_id = $1 and partition_desc = $2 and target = $3 \
                   and state = 'running' and lease_owner = $4 and lease_token = $5 \
                   and lease_until > pg_catalog.clock_timestamp()",
                &[
                    &claim.table_id,
                    &claim.partition_desc,
                    &claim.target,
                    &claim.owner,
                    &claim.lease_token,
                    &ttl_seconds,
                ],
            )
            .await?;
        transaction.commit().await?;
        Ok(updated == 1)
    }

    /// Fail a current text claim and schedule the legacy exponential retry,
    /// capped at five minutes.  Progress and the action bit remain durable.
    pub async fn fail_text_maintenance(
        &self,
        claim: &TextMaintenanceClaim,
        error: &str,
    ) -> Result<bool> {
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        require_vector_metadata_writer(&transaction, VectorMetadataRelation::TextQueue)
            .await?;
        let updated = transaction
            .execute(
                "update public.text_maintenance_queue \
                 set state = 'backoff', \
                     lease_owner = null, \
                     lease_until = null, \
                     next_run_at = pg_catalog.clock_timestamp() + \
                         (least($6::double precision, pg_catalog.power(2::double precision, least(attempts, 30))) \
                          * interval '1 second'), \
                     last_error = pg_catalog.left($7, 8192), \
                     updated_at = pg_catalog.clock_timestamp() \
                 where table_id = $1 and partition_desc = $2 and target = $3 \
                   and state = 'running' and lease_owner = $4 and lease_token = $5 \
                   and lease_until > pg_catalog.clock_timestamp()",
                &[
                    &claim.table_id,
                    &claim.partition_desc,
                    &claim.target,
                    &claim.owner,
                    &claim.lease_token,
                    &f64::from(MAX_RETRY_DELAY_SECONDS),
                    &error,
                ],
            )
            .await?;
        transaction.commit().await?;
        Ok(updated == 1)
    }

    /// Release a still-valid claim back to `pending` without advancing the
    /// completed watermark.  Used when table-level maintenance is switched
    /// off or otherwise suspended after the claim was acquired: the claimed
    /// work must stay visible to the next reconciliation once the table is
    /// eligible again.
    pub async fn release_text_maintenance(
        &self,
        claim: &TextMaintenanceClaim,
    ) -> Result<bool> {
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        require_vector_metadata_writer(&transaction, VectorMetadataRelation::TextQueue)
            .await?;
        let updated = transaction
            .execute(
                "update public.text_maintenance_queue \
                 set state = 'pending', \
                     lease_owner = null, \
                     lease_until = null, \
                     attempts = greatest(attempts - 1, 0), \
                     next_run_at = pg_catalog.clock_timestamp(), \
                     last_error = null, \
                     updated_at = pg_catalog.clock_timestamp() \
                 where table_id = $1 and partition_desc = $2 and target = $3 \
                   and state = 'running' and lease_owner = $4 and lease_token = $5 \
                   and lease_until > pg_catalog.clock_timestamp()",
                &[
                    &claim.table_id,
                    &claim.partition_desc,
                    &claim.target,
                    &claim.owner,
                    &claim.lease_token,
                ],
            )
            .await?;
        transaction.commit().await?;
        Ok(updated == 1)
    }

    /// Complete only this claim's captured target.  Newer desired versions,
    /// epochs, or actions keep the row pending; receipts stay intact.
    pub async fn complete_text_maintenance(
        &self,
        claim: &TextMaintenanceClaim,
    ) -> Result<bool> {
        let actions = claim.actions.bits();
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        require_vector_metadata_writer(&transaction, VectorMetadataRelation::TextQueue)
            .await?;
        let row = transaction
            .query_opt(
                "update public.text_maintenance_queue as q \
                 set completed_source_version = greatest(q.completed_source_version, $6), \
                     completed_index_epoch = greatest(q.completed_index_epoch, $7), \
                     requested_actions = case \
                         when q.desired_source_version > $6 or q.desired_index_epoch > $7 \
                             then q.requested_actions \
                         else q.requested_actions & ~$8::integer \
                     end, \
                     state = case \
                         when q.desired_source_version > $6 or q.desired_index_epoch > $7 \
                             then 'pending' \
                         when (q.requested_actions & ~$8::integer) <> 0 \
                             then 'pending' \
                         else 'idle' \
                     end, \
                     lease_owner = null, \
                     lease_until = null, \
                     attempts = 0, \
                     next_run_at = pg_catalog.clock_timestamp(), \
                     last_error = null, \
                     updated_at = pg_catalog.clock_timestamp() \
                 where q.table_id = $1 and q.partition_desc = $2 and q.target = $3 \
                   and q.state = 'running' and q.lease_owner = $4 \
                   and q.lease_token = $5 and q.lease_until > pg_catalog.clock_timestamp() \
                 returning q.state",
                &[
                    &claim.table_id,
                    &claim.partition_desc,
                    &claim.target,
                    &claim.owner,
                    &claim.lease_token,
                    &claim.source_version,
                    &claim.index_epoch,
                    &actions,
                ],
            )
            .await?;
        if row.is_some() {
            // Bound diagnostic receipts while keeping the newest configuration
            // identities and build evidence.
            transaction
                .execute(
                    r#"update public.text_maintenance_queue as q
                          set progress = pg_catalog.jsonb_set(
                                  q.progress,
                                  '{targets}',
                                  coalesce(
                                      (select pg_catalog.jsonb_object_agg(kept.key, kept.value)
                                         from (
                                             select key, value
                                               from pg_catalog.jsonb_each(q.progress -> 'targets')
                                              order by coalesce((value ->> 'built_at_unix_ms')::bigint, 0) desc,
                                                       key desc
                                              limit $4
                                         ) kept),
                                      '{}'::pg_catalog.jsonb))
                        where q.table_id = $1 and q.partition_desc = $2 and q.target = $3"#,
                    &[
                        &claim.table_id,
                        &claim.partition_desc,
                        &claim.target,
                        &MAX_PROGRESS_RECEIPTS,
                    ],
                )
                .await?;
        }
        transaction.commit().await?;
        Ok(row.is_some())
    }

    /// Replace the opaque progress receipt under the claim's captured target.
    /// Other captured targets and receipts stay intact.
    pub async fn record_text_maintenance_progress(
        &self,
        claim: &TextMaintenanceClaim,
        progress: &Value,
    ) -> Result<bool> {
        if !progress.is_object() {
            return Err(invalid(
                "text maintenance progress receipt must be a JSON object",
            ));
        }
        let target_key = claim.target_key();
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        require_vector_metadata_writer(&transaction, VectorMetadataRelation::TextQueue)
            .await?;
        let updated = transaction
            .execute(
                "update public.text_maintenance_queue \
                 set progress = pg_catalog.jsonb_set( \
                         coalesce(progress, '{\"targets\": {}}'::pg_catalog.jsonb), \
                         ARRAY['targets', $6]::pg_catalog.text[], $7::pg_catalog.jsonb, true), \
                     updated_at = pg_catalog.clock_timestamp() \
                 where table_id = $1 and partition_desc = $2 and target = $3 \
                   and state = 'running' and lease_owner = $4 and lease_token = $5 \
                   and lease_until > pg_catalog.clock_timestamp()",
                &[
                    &claim.table_id,
                    &claim.partition_desc,
                    &claim.target,
                    &claim.owner,
                    &claim.lease_token,
                    &target_key,
                    &progress,
                ],
            )
            .await?;
        transaction.commit().await?;
        Ok(updated == 1)
    }

    /// Read one text target row without changing its lease or retry state.
    pub async fn text_maintenance_status(
        &self,
        table_id: &str,
        partition_desc: &str,
        target: &str,
    ) -> Result<Option<TextMaintenanceStatus>> {
        validate_text_target(target)?;
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let row = guard
            .query_opt(
                "select table_id, partition_desc, target, desired_source_version, \
                        completed_source_version, desired_index_epoch, completed_index_epoch, \
                        requested_actions, state, priority, lease_owner, lease_token, \
                        lease_until, attempts, next_run_at, last_error, progress, \
                        created_at, updated_at \
                 from public.text_maintenance_queue \
                 where table_id = $1 and partition_desc = $2 and target = $3",
                QueryType::RW,
                &[&table_id, &partition_desc, &target],
            )
            .await?;
        row.map(|row| {
            let bits: i32 = row.get(7);
            let requested_actions =
                MaintenanceActions::from_bits(bits).ok_or_else(|| {
                    invalid(format!("invalid text maintenance action mask {bits}"))
                })?;
            Ok(TextMaintenanceStatus {
                table_id: row.get(0),
                partition_desc: row.get(1),
                target: row.get(2),
                desired_source_version: row.get(3),
                completed_source_version: row.get(4),
                desired_index_epoch: row.get(5),
                completed_index_epoch: row.get(6),
                requested_actions,
                state: TextMaintenanceState::parse(row.get::<_, String>(8).as_str())?,
                priority: row.get(9),
                lease_owner: row.get(10),
                lease_token: row.get(11),
                lease_until: row.get(12),
                attempts: row.get(13),
                next_run_at: row.get(14),
                last_error: row.get(15),
                progress: row.get(16),
                created_at: row.get(17),
                updated_at: row.get(18),
            })
        })
        .transpose()
    }
}

/// Ensure a text target inside a caller transaction.
///
/// Reconcile uses the insert/coalesce path so a backoff row is never reset.
/// The caller must have verified the owner-only metadata schema.
pub async fn ensure_text_in_transaction(
    transaction: &Transaction<'_>,
    request: &TextMaintenanceRequest,
) -> Result<()> {
    request.validate()?;
    transaction
        .execute(
            "insert into public.text_maintenance_queue as q \
             (table_id, partition_desc, target, desired_source_version, \
              desired_index_epoch, requested_actions, state, priority, next_run_at) \
             values ($1, $2, $3, $4, $5, $6, 'pending', $7, pg_catalog.clock_timestamp()) \
             on conflict (table_id, partition_desc, target) do update set \
                 desired_source_version = greatest(q.desired_source_version, excluded.desired_source_version), \
                 desired_index_epoch = greatest(q.desired_index_epoch, excluded.desired_index_epoch), \
                 requested_actions = q.requested_actions | excluded.requested_actions, \
                 priority = greatest(q.priority, excluded.priority), \
                 state = case when q.state = 'idle' and excluded.requested_actions <> 0 \
                              then 'pending' else q.state end, \
                 attempts = case when q.state = 'idle' and excluded.requested_actions <> 0 \
                                 then 0 else q.attempts end, \
                 last_error = case when q.state = 'idle' and excluded.requested_actions <> 0 \
                                   then null else q.last_error end, \
                 next_run_at = case when q.state = 'idle' and excluded.requested_actions <> 0 \
                                    then pg_catalog.clock_timestamp() else q.next_run_at end, \
                 updated_at = pg_catalog.clock_timestamp()",
            &[
                &request.table_id,
                &request.partition_desc,
                &request.target,
                &request.desired_source_version,
                &request.desired_index_epoch,
                &request.actions.bits(),
                &request.priority,
            ],
        )
        .await?;
    Ok(())
}

/// Explicitly enqueue a text target inside a caller transaction.  Non-running
/// rows reset retry state; running claims are left intact.
pub async fn enqueue_text_in_transaction(
    transaction: &Transaction<'_>,
    request: &TextMaintenanceRequest,
) -> Result<()> {
    request.validate()?;
    transaction
        .execute(
            "insert into public.text_maintenance_queue as q \
             (table_id, partition_desc, target, desired_source_version, \
              desired_index_epoch, requested_actions, state, priority, next_run_at) \
             values ($1, $2, $3, $4, $5, $6, 'pending', $7, pg_catalog.clock_timestamp()) \
             on conflict (table_id, partition_desc, target) do update set \
                 desired_source_version = greatest(q.desired_source_version, excluded.desired_source_version), \
                 desired_index_epoch = greatest(q.desired_index_epoch, excluded.desired_index_epoch), \
                 requested_actions = q.requested_actions | excluded.requested_actions, \
                 priority = greatest(q.priority, excluded.priority), \
                 state = case when q.state = 'running' then 'running' else 'pending' end, \
                 attempts = case when q.state = 'running' then q.attempts else 0 end, \
                 last_error = case when q.state = 'running' then q.last_error else null end, \
                 next_run_at = case when q.state = 'running' \
                                    then q.next_run_at else pg_catalog.clock_timestamp() end, \
                 updated_at = pg_catalog.clock_timestamp()",
            &[
                &request.table_id,
                &request.partition_desc,
                &request.target,
                &request.desired_source_version,
                &request.desired_index_epoch,
                &request.actions.bits(),
                &request.priority,
            ],
        )
        .await?;
    Ok(())
}

fn progress_target_key(source_version: i32, index_epoch: i64) -> String {
    format!("v{source_version}:e{index_epoch}")
}

fn lease_seconds(ttl: Duration) -> Result<f64> {
    let seconds = ttl.as_secs_f64();
    if seconds <= 0.0 || !seconds.is_finite() {
        return Err(invalid("maintenance lease TTL must be finite and positive"));
    }
    Ok(seconds)
}

fn invalid(message: impl Into<String>) -> LakeSoulMetaDataError {
    LakeSoulMetaDataError::Internal(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use lakesoul_metadata_proto::entity::TableInfo;

    fn table(properties: &str) -> TableInfo {
        TableInfo {
            table_id: "table-1".to_string(),
            table_schema: "[{\"name\":\"body\",\"type\":\"Utf8\"}]".to_string(),
            properties: properties.to_string(),
            partitions: "\"\"".to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn target_round_trips_and_rejects_foreign_prefixes() {
        let target = text_target("body").unwrap();
        assert_eq!(target, "text:body");
        assert_eq!(text_column(&target).unwrap(), "body");
        validate_text_target(&target).unwrap();
        assert!(text_target("").is_err());
        assert!(text_target("bad\0column").is_err());
        assert!(text_column("vector").is_err());
        assert!(validate_text_target("text:").is_err());
    }

    #[test]
    fn configured_columns_preserve_order_and_deduplicate() {
        let properties = r#"{"text_index_columns":"[{\"column\":\"title\"},{\"column\":\"body\"},{\"column\":\"title\"}]"}"#;
        assert_eq!(
            text_columns_from_properties(properties).unwrap(),
            vec!["title".to_string(), "body".to_string()]
        );
        let array_form = r#"{"text_index_columns":[{"column":"body"}]}"#;
        assert_eq!(
            text_columns_from_properties(array_form).unwrap(),
            vec!["body".to_string()]
        );
        assert!(text_columns_from_properties("not-json").is_err());
        assert_eq!(
            text_columns_from_properties(r#"{"other":true}"#).unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn config_identity_tracks_analyzer_cdc_and_schema_but_not_gc_knobs() {
        let base = r#"{"text_index_columns":"[{\"column\":\"body\",\"tokenizer\":\"default\",\"with_positions\":true,\"stored\":false,\"rebuild_mode\":\"none\",\"gc_enabled\":false}]","lakesoul_cdc_change_column":"op"}"#;
        let original = text_target_config(&table(base), "body")
            .unwrap()
            .expect("configured target");
        let gc_changed = r#"{"text_index_columns":"[{\"column\":\"body\",\"tokenizer\":\"default\",\"with_positions\":true,\"stored\":false,\"rebuild_mode\":\"auto\",\"gc_enabled\":true,\"gc_grace_seconds\":1}]","lakesoul_cdc_change_column":"op"}"#;
        assert_eq!(
            original,
            text_target_config(&table(gc_changed), "body")
                .unwrap()
                .unwrap()
        );
        let analyzer_changed = r#"{"text_index_columns":"[{\"column\":\"body\",\"tokenizer\":\"jieba\",\"with_positions\":true,\"stored\":false}]","lakesoul_cdc_change_column":"op"}"#;
        assert_ne!(
            original,
            text_target_config(&table(analyzer_changed), "body")
                .unwrap()
                .unwrap()
        );
        let cdc_changed = r#"{"text_index_columns":"[{\"column\":\"body\",\"tokenizer\":\"default\",\"with_positions\":true,\"stored\":false}]","lakesoul_cdc_change_column":"deleted"}"#;
        assert_ne!(
            original,
            text_target_config(&table(cdc_changed), "body")
                .unwrap()
                .unwrap()
        );
        let mut schema_changed = table(base);
        schema_changed.table_schema =
            "[{\"name\":\"body\",\"type\":\"LargeUtf8\"}]".to_string();
        assert_ne!(
            original,
            text_target_config(&schema_changed, "body")
                .unwrap()
                .unwrap()
        );
        let mut table_without_cdc = table(base);
        table_without_cdc.properties = r#"{"text_index_columns":"[{\"column\":\"body\",\"tokenizer\":\"default\",\"with_positions\":true,\"stored\":false}]"}"#.to_string();
        assert_ne!(
            original,
            text_target_config(&table_without_cdc, "body")
                .unwrap()
                .unwrap()
        );
        assert!(
            text_target_config(&table(base), "title").unwrap().is_none(),
            "an unconfigured column has no target identity"
        );
    }

    #[test]
    fn text_actions_are_exactly_catchup() {
        assert!(validate_text_actions(TEXT_CATCHUP).is_ok());
        assert!(validate_text_actions(MaintenanceActions::INDEX_CATCHUP).is_err());
        assert!(
            validate_text_actions(
                MaintenanceActions::TEXT_CATCHUP | MaintenanceActions::INDEX_CATCHUP
            )
            .is_err()
        );
        assert!(
            validate_text_actions(MaintenanceActions::from_bits(0).unwrap()).is_err()
        );
    }
}
