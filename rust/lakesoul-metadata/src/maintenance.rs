// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Durable, coalescing maintenance work for one table partition.
//!
//! Enqueueing and partition publication can share a PostgreSQL transaction.
//! Workers claim bounded batches with `SKIP LOCKED`; every claim obtains a new
//! fencing token from a database-wide sequence, so an expired worker cannot
//! heartbeat, publish progress, fail, or complete after reclaim or row recreation.
//! Progress receipts are stored under the target captured by the reporting claim.
//! The executor owns its steps; the typed `staging` array is reserved for index
//! artifacts protected only while their queue lease remains active.
//!
//! Source versions and index epochs are monotonic only within one partition
//! lifetime. A drop/restore or new partition lifetime must reset its queue row
//! under fenced publication before enqueueing the new target; `GREATEST` must
//! not carry a prior lifetime's watermarks or progress into the new partition.
//! Queue-row deletion never resets the fencing sequence.

use std::ops::BitOr;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use tokio_postgres::Transaction;

use crate::MetaDataClient;
use crate::error::{LakeSoulMetaDataError, Result};
use crate::index_source::{
    VectorMetadataRelation, require_vector_metadata_writer, secured_vector_relation,
};
use crate::pooled_client::QueryType;

mod vector_microbatch_suffix;
pub use vector_microbatch_suffix::VectorMicrobatchFile;

const ACTION_MASK: i32 = 0b11111;
const INITIAL_SOURCE_VERSION: i32 = -1;
const INITIAL_INDEX_EPOCH: i64 = -1;
const MAX_RETRY_DELAY_SECONDS: i32 = 300;

/// Requested kinds of partition maintenance, stored as a PostgreSQL bitmask.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct MaintenanceActions(i32);

impl MaintenanceActions {
    /// Compact source data files into a new partition version.
    pub const DATA_COMPACT: Self = Self(0b0001);
    /// Catch up the indexes after the source data has been published.
    pub const INDEX_CATCHUP: Self = Self(0b0010);
    /// Consolidate immutable index segments without retraining.
    pub const CONSOLIDATE: Self = Self(0b0100);
    /// Retrain the index from the current source snapshot.
    pub const RETRAIN: Self = Self(0b1000);
    /// Catch up deferred text indexes. Owned by the unified maintenance
    /// executor; does not advance vector source watermarks by itself.
    pub const TEXT_CATCHUP: Self = Self(0b10000);

    /// Construct a mask only when it contains known action bits.
    pub fn from_bits(bits: i32) -> Option<Self> {
        (bits >= 0 && bits & !ACTION_MASK == 0).then_some(Self(bits))
    }

    /// Raw PostgreSQL integer representation.
    pub fn bits(self) -> i32 {
        self.0
    }

    /// Whether every action in `other` is present in this mask.
    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    fn validate(self) -> Result<()> {
        if self.0 == 0 || Self::from_bits(self.0).is_none() {
            return Err(invalid(
                "maintenance actions must contain known action bits",
            ));
        }
        Ok(())
    }
}

impl BitOr for MaintenanceActions {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        Self(self.0 | rhs.0)
    }
}

/// A desired maintenance target to coalesce into the durable queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaintenanceRequest {
    pub table_id: String,
    pub partition_desc: String,
    /// Highest published source partition version that needs maintenance.
    pub desired_source_version: i32,
    /// Table index epoch captured by the request.
    pub desired_index_epoch: i64,
    pub actions: MaintenanceActions,
    pub priority: i32,
}

impl MaintenanceRequest {
    pub fn new(
        table_id: impl Into<String>,
        partition_desc: impl Into<String>,
        desired_source_version: i32,
        desired_index_epoch: i64,
        actions: MaintenanceActions,
        priority: i32,
    ) -> Result<Self> {
        let request = Self {
            table_id: table_id.into(),
            partition_desc: partition_desc.into(),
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
            return Err(invalid("maintenance table_id must not be empty"));
        }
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
        self.actions.validate()
    }
}

/// Receipt for one fenced execution of the queue row.
///
/// The source version, index epoch and action mask are snapshots from claim
/// time. A newer enqueue does not change this receipt; completion therefore
/// only advances the captured target and leaves newer work pending.
#[derive(Clone, Debug, PartialEq)]
pub struct MaintenanceClaim {
    pub table_id: String,
    pub partition_desc: String,
    pub source_version: i32,
    pub index_epoch: i64,
    pub actions: MaintenanceActions,
    pub priority: i32,
    pub owner: String,
    pub lease_token: i64,
    pub lease_until: DateTime<Utc>,
    pub attempts: i32,
    /// Opaque progress receipts for this and earlier captured targets.
    pub progress: Value,
}

impl MaintenanceClaim {
    /// Stable key under `progress.targets` for the claim's captured target.
    pub fn target_key(&self) -> String {
        progress_target_key(self.source_version, self.index_epoch)
    }

    /// Progress reported specifically for this captured target, if any.
    pub fn target_progress(&self) -> Option<&Value> {
        let target_key = self.target_key();
        self.progress.get("targets")?.get(target_key.as_str())
    }
}

/// Unpublished index objects protected by one active maintenance lease.
///
/// The prefix is relative to `index_prefix`, which uses the catalog's normalized
/// identity. Tokens are decimal strings in JSON so their full PostgreSQL bigint
/// precision survives progress readers that use floating-point JSON numbers.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StagedIndexArtifact {
    pub index_prefix: String,
    pub relative_prefix: String,
    pub lease_token: String,
}

impl StagedIndexArtifact {
    fn validate(&self) -> Result<()> {
        if staging_index_prefix(&self.index_prefix)? != self.index_prefix
            || staging_relative_prefix(&self.relative_prefix)? != self.relative_prefix
        {
            return Err(invalid(
                "index staging descriptor prefixes must be canonical",
            ));
        }
        let token = self.lease_token.parse::<i64>().map_err(|_| {
            invalid("index staging lease token must be a decimal bigint string")
        })?;
        if token <= 0 || token.to_string() != self.lease_token {
            return Err(invalid(
                "index staging lease token must be a positive canonical bigint string",
            ));
        }
        Ok(())
    }
}

/// Current queue state, including lease and retry diagnostics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaintenanceState {
    Idle,
    Pending,
    Running,
    Backoff,
}

impl MaintenanceState {
    fn parse(value: &str) -> Result<Self> {
        match value {
            "idle" => Ok(Self::Idle),
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "backoff" => Ok(Self::Backoff),
            other => Err(invalid(format!(
                "unknown maintenance queue state {other:?}"
            ))),
        }
    }
}

/// Read-only status for operators and tests.
#[derive(Clone, Debug, PartialEq)]
pub struct MaintenanceStatus {
    pub table_id: String,
    pub partition_desc: String,
    pub desired_source_version: i32,
    pub completed_source_version: i32,
    pub desired_index_epoch: i64,
    pub completed_index_epoch: i64,
    pub requested_actions: MaintenanceActions,
    pub state: MaintenanceState,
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

/// Optional vector scheduling thresholds. These are admission evidence, not
/// decoded-memory or visibility limits. An unknown enabled estimate executes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorMicrobatchPolicy {
    pub min_rows: Option<u64>,
    pub min_bytes: Option<u64>,
    pub max_wait: Duration,
}

impl VectorMicrobatchPolicy {
    pub fn validate(&self) -> Result<()> {
        if self.min_rows == Some(0) || self.min_bytes == Some(0) {
            return Err(invalid("vector microbatch thresholds must be positive"));
        }
        if self.max_wait < Duration::from_millis(1)
            || self.max_wait > Duration::from_secs(60)
        {
            return Err(invalid("vector microbatch max_wait must be in 1 ms..=60 s"));
        }
        Ok(())
    }
}

/// Measurements from one captured native definition and source version.
/// Rows count physical input records; bytes count physical stored file bytes.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorMicrobatchEstimate {
    pub table_id: String,
    pub partition_desc: String,
    pub source_version: i32,
    pub index_epoch: i64,
    pub definition: Value,
    pub pending_rows: Option<u64>,
    pub pending_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorMicrobatchCandidate {
    pub status: MaintenanceStatus,
    pub current_source_version: Option<i32>,
    pub current_index_epoch: Option<i64>,
    /// Null means missing, oversized or otherwise unknown: execute immediately.
    pub definition: Value,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct VectorMicrobatchClaimBatch {
    pub claims: Vec<MaintenanceClaim>,
    pub waiting_count: usize,
    /// Time until the earliest unleased catchup deadline in this bounded scan.
    pub next_wake: Option<Duration>,
}

/// Exact table identity shared by the metadata admission and DF estimator.
/// No native metadata is modified and no additional hashing dependency is used.
pub fn vector_microbatch_definition(
    table: &lakesoul_metadata_proto::entity::TableInfo,
) -> Result<Value> {
    let raw_bytes = [
        table.table_id.len(),
        table.table_name.len(),
        table.table_namespace.len(),
        table.table_path.len(),
        table.table_schema.len(),
        table.properties.len(),
        table.partitions.len(),
        table.table_schema_arrow_ipc_json_hash.len(),
        table.domain.len(),
        table.creator.len(),
        table.table_schema_arrow_ipc.len().saturating_mul(2),
    ]
    .into_iter()
    .try_fold(0usize, |sum, size| sum.checked_add(size))
    .ok_or_else(|| invalid("vector microbatch definition size overflow"))?;
    if raw_bytes > VECTOR_MICROBATCH_DEFINITION_BYTES {
        return Err(invalid("vector microbatch definition exceeds 64 KiB"));
    }
    let properties: Value = serde_json::from_str(&table.properties)?;
    if !properties.is_object() {
        return Err(invalid(
            "vector microbatch properties must be a JSON object",
        ));
    }
    let mut ipc = String::with_capacity(table.table_schema_arrow_ipc.len() * 2);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in &table.table_schema_arrow_ipc {
        ipc.push(HEX[(byte >> 4) as usize] as char);
        ipc.push(HEX[(byte & 15) as usize] as char);
    }
    let value = serde_json::json!({
        "table_id":table.table_id, "table_name":table.table_name,
        "table_namespace":table.table_namespace, "table_path":table.table_path,
        "table_schema":table.table_schema, "table_schema_arrow_ipc":ipc,
        "table_schema_arrow_ipc_json_hash":table.table_schema_arrow_ipc_json_hash,
        "partitions":table.partitions, "properties":properties,
        "domain":table.domain, "creator":table.creator,
    });
    if !microbatch_json_fits(&value, VECTOR_MICROBATCH_DEFINITION_BYTES) {
        return Err(invalid(
            "vector microbatch definition exceeds its JSON budget",
        ));
    }
    Ok(value)
}

impl MetaDataClient {
    /// Coalesce one maintenance request into the queue.
    pub async fn enqueue_maintenance(&self, request: &MaintenanceRequest) -> Result<()> {
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        enqueue_in_transaction(&transaction, request).await?;
        transaction.commit().await?;
        Ok(())
    }

    /// Read-only watermarks of the durable vector maintenance queue.
    ///
    /// This is a diagnostic view for vector operators: it never claims, leases,
    /// enqueues, or mutates any row. `table_id = None` reports every table.
    pub async fn vector_maintenance_watermarks(
        &self,
        table_id: Option<&str>,
    ) -> Result<serde_json::Value> {
        let pool = self.pooled_client().lock().await.primary_only();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let rows = tx
            .query(
                "select q.table_id, t.table_name, q.partition_desc, q.state, \
                    q.requested_actions, q.desired_source_version, \
                    q.completed_source_version, q.desired_index_epoch, \
                    q.completed_index_epoch, q.attempts, q.last_error, \
                    q.next_run_at, q.lease_owner, q.updated_at, \
                    (extract(epoch from (pg_catalog.clock_timestamp() - q.updated_at)) * 1000.0)::double precision, \
                    (select count(*) from pg_catalog.jsonb_object_keys( \
                        coalesce(q.progress->'targets', '{}'::jsonb))) \
                 from public.maintenance_queue q \
                 join public.table_info t on t.table_id = q.table_id \
                 where ($1::text is null or q.table_id = $1) \
                 order by q.table_id, q.partition_desc",
                &[&table_id],
            )
            .await?;
        let mut entries = Vec::with_capacity(rows.len());
        for row in &rows {
            let desired_source_version: i32 = row.get(5);
            let completed_source_version: i32 = row.get(6);
            let desired_index_epoch: i64 = row.get(7);
            let completed_index_epoch: i64 = row.get(8);
            entries.push(serde_json::json!({
                "table_id": row.get::<_, String>(0),
                "table_name": row.get::<_, String>(1),
                "partition": row.get::<_, String>(2),
                "state": row.get::<_, String>(3),
                "requested_actions": row.get::<_, i32>(4),
                "desired_source_version": desired_source_version,
                "completed_source_version": completed_source_version,
                "pending_versions": desired_source_version
                    .saturating_sub(completed_source_version),
                "index_epoch": desired_index_epoch,
                "completed_index_epoch": completed_index_epoch,
                "pending_epochs": desired_index_epoch
                    .saturating_sub(completed_index_epoch),
                "attempts": row.get::<_, i32>(9),
                "last_error": row.get::<_, Option<String>>(10),
                "next_run_at": row
                    .get::<_, chrono::DateTime<chrono::Utc>>(11)
                    .to_rfc3339(),
                "lease_owner": row.get::<_, Option<String>>(12),
                "updated_at": row
                    .get::<_, chrono::DateTime<chrono::Utc>>(13)
                    .to_rfc3339(),
                "age_ms": row.get::<_, f64>(14),
                "progress_targets": row.get::<_, i64>(15),
            }));
        }
        tx.commit().await?;
        let pending = entries
            .iter()
            .filter(|entry| entry["state"] != "idle")
            .count();
        let tables = entries
            .iter()
            .filter_map(|entry| entry["table_id"].as_str())
            .collect::<std::collections::HashSet<_>>()
            .len();
        Ok(serde_json::json!({
            "tables": tables,
            "rows": entries.len(),
            "pending": pending,
            "idle": entries.len().saturating_sub(pending),
            "entries": entries,
        }))
    }

    /// Read-only physical watermarks of the current vector index views under
    /// the given shard prefixes.
    ///
    /// This is a diagnostic view for vector operators: it opens a read-only
    /// RepeatableRead transaction, selects the latest commit per shard, and
    /// aggregates the segment count, encoded bytes, and the largest per-cluster
    /// segment count. At most `limit` shards are decoded; callers page or sample
    /// by passing narrower prefixes and/or a smaller limit.
    pub async fn vector_shard_watermarks(
        &self,
        prefixes: &[String],
        limit: usize,
    ) -> Result<serde_json::Value> {
        let limit = limit.clamp(1, 4096);
        let pool = self.pooled_client().lock().await.primary_only();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let fetch = i64::try_from(limit + 1).map_err(|_| {
            LakeSoulMetaDataError::Internal(
                "vector shard watermark limit overflow".to_string(),
            )
        })?;
        let rows = tx
            .query(
                "select s.index_prefix, c.generation, c.version, c.mutation_records, \
                    pg_catalog.jsonb_array_length(c.segments)::bigint, \
                    coalesce((select sum(coalesce((seg->>'file_size')::bigint, 0)) \
                              from pg_catalog.jsonb_array_elements(c.segments) seg), 0)::bigint, \
                    coalesce((select max(cnt) from ( \
                        select count(*)::bigint as cnt \
                        from pg_catalog.jsonb_array_elements(c.segments) seg \
                        group by seg->>'cluster_id') counts), 0)::bigint \
                 from public.index_shard s \
                 join lateral ( \
                     select ic.generation, ic.version, ic.segments, ic.mutation_records \
                     from public.index_commit ic where ic.shard_id = s.shard_id \
                     order by ic.generation desc, ic.version desc limit 1) c on true \
                 where s.kind = 'vector' \
                   and exists (select 1 from unnest($1::text[]) as p(prefix) \
                               where starts_with(s.index_prefix, p.prefix)) \
                 order by s.index_prefix collate \"C\" \
                 limit $2",
                &[&prefixes, &fetch],
            )
            .await?;
        let truncated = rows.len() > limit;
        let mut entries = Vec::with_capacity(rows.len().min(limit));
        let mut total_segments = 0u64;
        let mut total_bytes = 0u64;
        let mut max_cluster_segments = 0u64;
        for row in rows.iter().take(limit) {
            let segments = u64::try_from(row.get::<_, i64>(4)).map_err(|_| {
                LakeSoulMetaDataError::Internal(
                    "negative vector segment count in catalog".to_string(),
                )
            })?;
            let bytes = u64::try_from(row.get::<_, i64>(5)).map_err(|_| {
                LakeSoulMetaDataError::Internal(
                    "negative vector segment bytes in catalog".to_string(),
                )
            })?;
            let cluster_segments = u64::try_from(row.get::<_, i64>(6)).map_err(|_| {
                LakeSoulMetaDataError::Internal(
                    "negative vector cluster segment count".to_string(),
                )
            })?;
            total_segments += segments;
            total_bytes += bytes;
            max_cluster_segments = max_cluster_segments.max(cluster_segments);
            entries.push(serde_json::json!({
                "index_prefix": row.get::<_, String>(0),
                "generation": row.get::<_, i64>(1),
                "version": row.get::<_, i64>(2),
                "mutation_records": row.get::<_, i32>(3),
                "segments": segments,
                "encoded_bytes": bytes,
                "max_cluster_segments": cluster_segments,
            }));
        }
        tx.commit().await?;
        Ok(serde_json::json!({
            "prefixes": prefixes.len(),
            "shards": entries.len(),
            "limit": limit,
            "truncated": truncated,
            "totals": {
                "segments": total_segments,
                "encoded_bytes": total_bytes,
                "max_cluster_segments": max_cluster_segments,
            },
            "entries": entries,
        }))
    }

    /// Claim up to `limit` due tasks, ordered by priority and schedule time.
    /// Expired running leases are reclaimed and receive a new fencing token.
    pub async fn claim_maintenance(
        &self,
        owner: &str,
        limit: usize,
        lease_ttl: Duration,
    ) -> Result<Vec<MaintenanceClaim>> {
        self.claim_maintenance_with_filter(owner, limit, lease_ttl, None, None)
            .await
    }

    /// Claim one specific table partition. This is useful for targeted workers
    /// and avoids unrelated queue rows being claimed by focused maintenance
    /// integrations.
    pub async fn claim_maintenance_for_partition(
        &self,
        owner: &str,
        table_id: &str,
        partition_desc: &str,
        lease_ttl: Duration,
    ) -> Result<Option<MaintenanceClaim>> {
        if table_id.is_empty() {
            return Err(invalid("maintenance table_id must not be empty"));
        }
        let mut claims = self
            .claim_maintenance_with_filter(
                owner,
                1,
                lease_ttl,
                Some((table_id, Some(partition_desc))),
                None,
            )
            .await?;
        Ok(claims.pop())
    }

    /// Claim the supported action subset while leaving other executors' bits
    /// pending on the same durable partition row.
    pub async fn claim_maintenance_actions(
        &self,
        owner: &str,
        limit: usize,
        lease_ttl: Duration,
        actions: MaintenanceActions,
    ) -> Result<Vec<MaintenanceClaim>> {
        actions.validate()?;
        self.claim_maintenance_with_filter(
            owner,
            limit,
            lease_ttl,
            None,
            Some(actions.bits()),
        )
        .await
    }

    /// Limit a specialized executor to one table without consuming other queues.
    pub async fn claim_maintenance_actions_for_table(
        &self,
        owner: &str,
        table_id: &str,
        limit: usize,
        lease_ttl: Duration,
        actions: MaintenanceActions,
    ) -> Result<Vec<MaintenanceClaim>> {
        if table_id.is_empty() {
            return Err(invalid("maintenance table_id must not be empty"));
        }
        actions.validate()?;
        self.claim_maintenance_with_filter(
            owner,
            limit,
            lease_ttl,
            Some((table_id, None)),
            Some(actions.bits()),
        )
        .await
    }

    /// Claim only a vector executor's requested actions for one logical partition.
    pub async fn claim_maintenance_actions_for_partition(
        &self,
        owner: &str,
        table_id: &str,
        partition_desc: &str,
        lease_ttl: Duration,
        actions: MaintenanceActions,
    ) -> Result<Option<MaintenanceClaim>> {
        if table_id.is_empty() {
            return Err(invalid("maintenance table_id must not be empty"));
        }
        actions.validate()?;
        let mut claims = self
            .claim_maintenance_with_filter(
                owner,
                1,
                lease_ttl,
                Some((table_id, Some(partition_desc))),
                Some(actions.bits()),
            )
            .await?;
        Ok(claims.pop())
    }

    async fn claim_maintenance_with_filter(
        &self,
        owner: &str,
        limit: usize,
        lease_ttl: Duration,
        filter: Option<(&str, Option<&str>)>,
        actions: Option<i32>,
    ) -> Result<Vec<MaintenanceClaim>> {
        if owner.trim().is_empty() {
            return Err(invalid("maintenance lease owner must not be empty"));
        }
        if limit == 0 || limit > i64::MAX as usize {
            return Err(invalid("maintenance claim limit must be in 1..=i64::MAX"));
        }
        let ttl_seconds = lease_seconds(lease_ttl)?;
        let limit = limit as i64;
        let (table_filter, partition_filter) = filter
            .map(|(table_id, partition_desc)| (Some(table_id), partition_desc))
            .unwrap_or((None, None));

        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        require_vector_metadata_writer(&transaction, VectorMetadataRelation::Queue)
            .await?;
        let rows = transaction
            .query(
                "with candidates as (\
                    select table_id, partition_desc \
                    from public.maintenance_queue \
                    where ((state in ('pending', 'backoff') \
                            and next_run_at <= pg_catalog.clock_timestamp()) \
                        or (state = 'running' and lease_until <= pg_catalog.clock_timestamp())) \
                      and ($4::pg_catalog.text is null or table_id = $4) \
                      and ($5::pg_catalog.text is null or partition_desc = $5) \
                       and ($6::integer is null or (requested_actions & $6) <> 0) \
                    order by priority desc, \
                        case when state = 'running' then lease_until else next_run_at end, \
                        updated_at, table_id, partition_desc \
                    for update skip locked \
                    limit $1 \
                 ) \
                 update public.maintenance_queue as q \
                 set state = 'running', \
                     lease_owner = $2, \
                     lease_token = pg_catalog.nextval('public.maintenance_queue_lease_token_seq'::pg_catalog.regclass), \
                     lease_until = pg_catalog.clock_timestamp() + ($3::double precision * interval '1 second'), \
                     attempts = q.attempts + 1, \
                     updated_at = pg_catalog.clock_timestamp() \
                 from candidates c \
                 where q.table_id = c.table_id \
                   and q.partition_desc = c.partition_desc \
                 returning q.table_id, q.partition_desc, q.desired_source_version, \
                     q.desired_index_epoch, (q.requested_actions & coalesce($6::integer,q.requested_actions)), q.priority, \
                     q.lease_owner, q.lease_token, q.lease_until, q.attempts, q.progress",
                &[
                    &limit,
                    &owner,
                    &ttl_seconds,
                    &table_filter,
                    &partition_filter,
                    &actions,
                ],
            )
            .await?;
        let claims = rows
            .into_iter()
            .map(|row| {
                let bits: i32 = row.get(4);
                let actions = MaintenanceActions::from_bits(bits).ok_or_else(|| {
                    invalid(format!("invalid maintenance action mask {bits}"))
                })?;
                actions.validate()?;
                Ok(MaintenanceClaim {
                    table_id: row.get(0),
                    partition_desc: row.get(1),
                    source_version: row.get(2),
                    index_epoch: row.get(3),
                    actions,
                    priority: row.get(5),
                    owner: row.get(6),
                    lease_token: row.get(7),
                    lease_until: row.get(8),
                    attempts: row.get(9),
                    progress: row.get(10),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        transaction.commit().await?;
        Ok(claims)
    }

    /// Prune vector-owned history only; preserve opaque fields and current pins.
    pub async fn prune_vector_maintenance_progress(
        &self,
        claim: &MaintenanceClaim,
        keep_targets: usize,
    ) -> Result<bool> {
        if keep_targets == 0 {
            return Err(invalid("maintenance receipt retention must be positive"));
        }
        let pool = self.pooled_client().lock().await.clone();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection.transaction().await?;
        if !validate_claim_in_transaction(&tx, claim).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        let mut progress: Value = tx.query_one("select progress from public.maintenance_queue where table_id=$1 and partition_desc=$2", &[&claim.table_id, &claim.partition_desc]).await?.get(0);
        let targets = progress
            .get_mut("targets")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| invalid("maintenance progress targets must be an object"))?;
        let mut ordered: Vec<_> = targets
            .keys()
            .filter_map(|key| {
                let (source, epoch) = key.strip_prefix('v')?.split_once(":e")?;
                Some((
                    epoch.parse::<i64>().ok()?,
                    source.parse::<i32>().ok()?,
                    key.clone(),
                ))
            })
            .collect();
        ordered.sort();
        let mut keep: std::collections::HashSet<String> = ordered
            .into_iter()
            .rev()
            .take(keep_targets)
            .map(|(_, _, key)| key)
            .collect();
        keep.insert(claim.target_key());
        let token = claim.lease_token.to_string();
        let mut empty = Vec::new();
        for (key, receipt) in targets.iter_mut() {
            let Some(object) = receipt.as_object_mut() else {
                continue;
            };
            if let Some(staging) = object.get_mut("staging").and_then(Value::as_array_mut)
            {
                staging.retain(|descriptor| {
                    match serde_json::from_value::<StagedIndexArtifact>(
                        descriptor.clone(),
                    ) {
                        Ok(artifact) if artifact.validate().is_ok() => {
                            artifact.lease_token == token
                        }
                        _ => true,
                    }
                });
                if staging.is_empty() {
                    object.remove("staging");
                }
            }
            if !keep.contains(key) {
                object.remove("vector_catchup");
                object.remove("vector_consolidation");
            }
            if object.is_empty() {
                empty.push(key.clone());
            }
        }
        for key in empty {
            targets.remove(&key);
        }
        let updated = tx.execute("update public.maintenance_queue set progress=$5,updated_at=pg_catalog.clock_timestamp() where table_id=$1 and partition_desc=$2 and state='running' and lease_owner=$3 and lease_token=$4 and lease_until>pg_catalog.clock_timestamp()", &[&claim.table_id, &claim.partition_desc, &claim.owner, &claim.lease_token, &progress]).await?;
        if updated == 1 {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
        Ok(updated == 1)
    }

    /// Extend a currently valid claim. A stale or expired receipt returns false.
    pub async fn heartbeat_maintenance(
        &self,
        claim: &MaintenanceClaim,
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
        // Renewal visibility is serialized with a GC protection snapshot. Take
        // this before the queue row, never after holding a row for update.
        lock_staging_lease_visibility(
            &transaction,
            &claim.table_id,
            &claim.partition_desc,
            false,
        )
        .await?;
        if !validate_claim_in_transaction(&transaction, claim).await? {
            transaction.rollback().await?;
            return Ok(false);
        }
        let updated = transaction
            .execute(
                "update public.maintenance_queue \
                 set lease_until = greatest(lease_until, pg_catalog.clock_timestamp() + ($5::double precision * interval '1 second')), \
                     updated_at = pg_catalog.clock_timestamp() \
                 where table_id = $1 and partition_desc = $2 and state = 'running' \
                   and lease_owner = $3 and lease_token = $4 \
                   and lease_until > pg_catalog.clock_timestamp()",
                &[
                    &claim.table_id,
                    &claim.partition_desc,
                    &claim.owner,
                    &claim.lease_token,
                    &ttl_seconds,
                ],
            )
            .await?;
        transaction.commit().await?;
        Ok(updated == 1)
    }

    /// Replace the opaque progress receipt under the claim's captured target.
    pub async fn record_maintenance_progress(
        &self,
        claim: &MaintenanceClaim,
        progress: &Value,
    ) -> Result<bool> {
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        let updated =
            record_progress_in_transaction(&transaction, claim, progress).await?;
        if updated {
            transaction.commit().await?;
        } else {
            transaction.rollback().await?;
        }
        Ok(updated)
    }

    /// Register an output namespace before uploading any index artifacts.
    ///
    /// Registrations for parallel buckets merge into the current stored receipt
    /// under the claim's captured target, rather than its claim-time progress.
    /// A false result means the caller must not upload using this claim. This
    /// protects only an active queue lease: callers must maintain that lease and
    /// validate it again inside the eventual publication transaction.
    pub async fn register_index_staging(
        &self,
        claim: &MaintenanceClaim,
        index_prefix: &str,
        relative_prefix: &str,
    ) -> Result<bool> {
        let artifact = StagedIndexArtifact {
            index_prefix: staging_index_prefix(index_prefix)?,
            relative_prefix: staging_relative_prefix(relative_prefix)?,
            lease_token: claim.lease_token.to_string(),
        };
        artifact.validate()?;
        let pool = self.pooled_client();
        let primary = pool.lock().await.primary_only();
        let mut connection = primary.get(QueryType::RW).await?;
        let transaction = connection
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::ReadCommitted)
            .start()
            .await?;
        // Acquire the prefix before the claim row. Publishers composing these
        // locks must keep the same order. A sweep that
        // read its protection set before registration must finish before the
        // caller receives success and starts uploading into this namespace.
        crate::index_catalog::lock_vector_staging_prefix(
            &transaction,
            &artifact.index_prefix,
        )
        .await?;
        if !validate_claim_in_transaction(&transaction, claim).await? {
            transaction.rollback().await?;
            return Ok(false);
        }
        let current: Value = transaction
            .query_one(
                "select progress from public.maintenance_queue where table_id = $1 and partition_desc = $2",
                &[&claim.table_id, &claim.partition_desc],
            )
            .await?
            .get(0);
        let targets = current
            .get("targets")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                invalid("maintenance progress targets must be a JSON object")
            })?;
        let target_key = claim.target_key();
        let mut receipt = targets
            .get(&target_key)
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        let receipt_object = receipt.as_object_mut().ok_or_else(|| {
            invalid("maintenance progress receipt must be a JSON object")
        })?;
        let staging = receipt_object
            .entry("staging")
            .or_insert_with(|| Value::Array(Vec::new()))
            .as_array_mut()
            .ok_or_else(|| invalid("index staging receipt must be a JSON array"))?;
        let descriptor = serde_json::to_value(artifact)?;
        if !staging.contains(&descriptor) {
            staging.push(descriptor);
        }
        let updated =
            record_progress_in_transaction(&transaction, claim, &receipt).await?;
        if updated {
            transaction.commit().await?;
        } else {
            transaction.rollback().await?;
        }
        Ok(updated)
    }

    /// Fail a current claim and schedule an exponential retry, capped at five
    /// minutes. The action mask and opaque progress remain durable.
    pub async fn fail_maintenance(
        &self,
        claim: &MaintenanceClaim,
        error: &str,
    ) -> Result<bool> {
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        if !validate_claim_in_transaction(&transaction, claim).await? {
            transaction.rollback().await?;
            return Ok(false);
        }
        let updated = transaction
            .execute(
                "update public.maintenance_queue \
                 set state = 'backoff', \
                     lease_owner = null, \
                     lease_until = null, \
                     next_run_at = pg_catalog.clock_timestamp() + \
                         (least($5::double precision, pg_catalog.power(2::double precision, least(attempts, 30))) \
                          * interval '1 second'), \
                     last_error = pg_catalog.left($6, 8192), \
                     updated_at = pg_catalog.clock_timestamp() \
                 where table_id = $1 and partition_desc = $2 and state = 'running' \
                   and lease_owner = $3 and lease_token = $4 \
                   and lease_until > pg_catalog.clock_timestamp()",
                &[
                    &claim.table_id,
                    &claim.partition_desc,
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

    /// Complete only this claim's captured target. Newer versions or actions
    /// remain requested and return to pending; progress receipts are preserved.
    pub async fn complete_maintenance(&self, claim: &MaintenanceClaim) -> Result<bool> {
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        let updated = complete_in_transaction(&transaction, claim).await?;
        if updated {
            transaction.commit().await?;
        } else {
            transaction.rollback().await?;
        }
        Ok(updated)
    }

    /// Complete a vector-owned subset of the claim's captured action bits.
    ///
    /// Unlike [`Self::complete_maintenance`], this never acknowledges source
    /// data compaction or index retraining. A consolidation-only pass can clear
    /// its bit without advancing either source watermark.
    pub async fn complete_vector_actions(
        &self,
        claim: &MaintenanceClaim,
        completed: MaintenanceActions,
        advance_source: bool,
    ) -> Result<bool> {
        const VECTOR_ACTION_MASK: i32 = 0b0110;
        let completed_bits = completed.bits();
        if MaintenanceActions::from_bits(completed_bits).is_none()
            || completed_bits & !VECTOR_ACTION_MASK != 0
            || completed_bits & !claim.actions.bits() != 0
        {
            return Err(invalid(
                "completed vector actions must be a subset of captured index catchup/consolidation actions",
            ));
        }
        if advance_source && !completed.contains(MaintenanceActions::INDEX_CATCHUP) {
            return Err(invalid(
                "source watermarks may advance only when index catchup is completed",
            ));
        }

        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let mut connection = guard.get(QueryType::RW).await?;
        let transaction = connection.transaction().await?;
        if !validate_claim_in_transaction(&transaction, claim).await? {
            transaction.rollback().await?;
            return Ok(false);
        }

        let updated = complete_vector_bits_in_transaction(
            &transaction,
            claim,
            completed_bits,
            advance_source,
        )
        .await?;
        if updated {
            transaction.commit().await?;
            Ok(true)
        } else {
            transaction.rollback().await?;
            Ok(false)
        }
    }

    /// Read a queue row without modifying its lease or retry state.
    pub async fn maintenance_status(
        &self,
        table_id: &str,
        partition_desc: &str,
    ) -> Result<Option<MaintenanceStatus>> {
        let pool = self.pooled_client();
        let guard = pool.lock().await.clone();
        let row = guard
            .query_opt(
                concat!("select table_id, partition_desc, desired_source_version, \
                        completed_source_version, desired_index_epoch, completed_index_epoch, \
                        requested_actions, state, priority, lease_owner, lease_token, \
                        lease_until, attempts, next_run_at, last_error, progress, \
                        created_at, updated_at \
                 from public.maintenance_queue where table_id = $1 and partition_desc = $2 and ",
                 secured_vector_relation!("maintenance_queue")),
                QueryType::RW,
                &[&table_id, &partition_desc],
            )
            .await?;
        row.map(|row| {
            let bits: i32 = row.get(6);
            let requested_actions =
                MaintenanceActions::from_bits(bits).ok_or_else(|| {
                    invalid(format!("invalid maintenance action mask {bits}"))
                })?;
            Ok(MaintenanceStatus {
                table_id: row.get(0),
                partition_desc: row.get(1),
                desired_source_version: row.get(2),
                completed_source_version: row.get(3),
                desired_index_epoch: row.get(4),
                completed_index_epoch: row.get(5),
                requested_actions,
                state: MaintenanceState::parse(row.get::<_, String>(7).as_str())?,
                priority: row.get(8),
                lease_owner: row.get(9),
                lease_token: row.get(10),
                lease_until: row.get(11),
                attempts: row.get(12),
                next_run_at: row.get(13),
                last_error: row.get(14),
                progress: row.get(15),
                created_at: row.get(16),
                updated_at: row.get(17),
            })
        })
        .transpose()
    }
}

// The representation matches vector_microbatch_definition. The CASE bounds
// the returned metadata before the PostgreSQL driver allocates its JSON value.
macro_rules! microbatch_definition_sql {
    () => {
        "case when octet_length(t.table_path)::bigint+octet_length(t.table_schema) \
          +octet_length(t.properties::text)+octet_length(coalesce(t.table_schema_arrow_ipc,''::bytea))*2 \
          +octet_length(t.partitions)+octet_length(coalesce(t.table_schema_arrow_ipc_json_hash,'')) \
          +octet_length(t.table_id)+octet_length(coalesce(t.table_name,'')) \
          +octet_length(t.table_namespace)+octet_length(coalesce(t.domain,'')) \
          +octet_length(coalesce(t.creator,''))<=65536 then jsonb_build_object( \
          'table_id',t.table_id,'table_name',coalesce(t.table_name,''), \
          'table_namespace',t.table_namespace,'table_path',t.table_path, \
          'table_schema',t.table_schema,'table_schema_arrow_ipc',encode(coalesce(t.table_schema_arrow_ipc,''::bytea),'hex'), \
          'table_schema_arrow_ipc_json_hash',coalesce(t.table_schema_arrow_ipc_json_hash,''), \
          'partitions',t.partitions,'properties',t.properties::jsonb, \
          'domain',coalesce(t.domain,''),'creator',coalesce(t.creator,'')) end"
    };
}

macro_rules! microbatch_status_columns {
    () => {
        "q.table_id,q.partition_desc,q.desired_source_version,q.completed_source_version, \
         q.desired_index_epoch,q.completed_index_epoch,q.requested_actions,q.state, \
         q.priority,q.lease_owner,q.lease_token,q.lease_until,q.attempts,q.next_run_at, \
         q.last_error,case when octet_length(q.progress::text)<=262144 then q.progress \
          else '{\"targets\":{}}'::jsonb end as progress,q.created_at,q.updated_at"
    };
}

impl MetaDataClient {
    /// Opt-in vector enqueue. Retry backoff is independent of batching age.
    /// Existing unknown catchup debt never receives a new waiting window.
    pub async fn enqueue_vector_microbatch(
        &self,
        request: &MaintenanceRequest,
    ) -> Result<()> {
        request.validate()?;
        if request.actions.bits() & !VECTOR_MICROBATCH_ACTIONS != 0 {
            return Err(invalid(
                "vector microbatch enqueue accepts only vector actions",
            ));
        }
        microbatch_text(&request.table_id, 4096, "table_id")?;
        microbatch_text(&request.partition_desc, 16384, "partition_desc")?;
        let pool = self.pooled_client().lock().await.primary_only();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection.transaction().await?;
        require_vector_metadata_writer(&tx, VectorMetadataRelation::Queue).await?;
        tx.execute(
            "insert into public.maintenance_queue(table_id,partition_desc,state) \
             values($1,$2,'pending') on conflict(table_id,partition_desc) do nothing",
            &[&request.table_id, &request.partition_desc],
        )
        .await?;
        let row = tx.query_one(concat!("select ", microbatch_status_columns!(),
            ",pg_catalog.clock_timestamp() as db_now from public.maintenance_queue q \
             where q.table_id=$1 and q.partition_desc=$2 for update of q"),
            &[&request.table_id, &request.partition_desc],
        ).await?;
        let old = microbatch_status(&row)?;
        let now: DateTime<Utc> = row.try_get("db_now")?;
        let mut anchor: Option<Value> = None;
        // The anchor records when the current target first started waiting for
        // a batch. It must also be created for the first request of a target
        // that is already behind (data committed before the worker enqueued
        // it): otherwise the bounded batch estimate can never delay a claim.
        if request.actions.contains(MaintenanceActions::INDEX_CATCHUP)
            && !old
                .requested_actions
                .contains(MaintenanceActions::INDEX_CATCHUP)
        {
            let (version, epoch, definition) =
                microbatch_current(&tx, &request.table_id, &request.partition_desc)
                    .await?;
            // The caller's epoch can be stale relative to a concurrent
            // re-declaration; the current definition already carries the
            // authoritative epoch, and the queue upsert advances the desired
            // epoch to it. Only a future epoch is rejected.
            if version == Some(request.desired_source_version)
                && epoch.is_some_and(|current| request.desired_index_epoch <= current)
                && definition.is_object()
                && request.desired_source_version >= 0
            {
                anchor = Some(serde_json::json!({
                    "table_id":request.table_id,"partition_desc":request.partition_desc,
                    "index_epoch":epoch.unwrap_or(request.desired_index_epoch),"definition":definition,
                    "first_source_version":request.desired_source_version,
                    "pending_since_db":now.to_rfc3339_opts(chrono::SecondsFormat::Micros,true),
                }));
            }
        }
        tx.execute(
            "update public.maintenance_queue set \
             desired_source_version=greatest(desired_source_version,$3), \
             desired_index_epoch=greatest(desired_index_epoch,$4), \
             requested_actions=requested_actions|$5, \
             state=case when state in ('running','backoff') then state else 'pending' end, \
             priority=greatest(priority,$6), \
             next_run_at=case when state in ('running','backoff') then next_run_at else $7 end, \
             attempts=case when state in ('running','backoff') then attempts else 0 end, \
             last_error=case when state in ('running','backoff') then last_error else null end, \
             progress=case when $8::jsonb is not null then \
               pg_catalog.jsonb_set(progress,'{vector_microbatch_v1}',$8,true) \
               when(requested_actions & 2)=0 and($5 & 2)<>0 then progress-'vector_microbatch_v1' \
               else progress end,updated_at=$7 \
             where table_id=$1 and partition_desc=$2",
            &[&request.table_id,&request.partition_desc,&request.desired_source_version,
              &request.desired_index_epoch,&request.actions.bits(),&request.priority,&now,&anchor],
        ).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Bounded primary metadata candidates. Unknown definitions never authorize
    /// delaying a claim; this performs no object-store or native data reads.
    pub async fn vector_microbatch_candidates(
        &self,
        table_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<VectorMicrobatchCandidate>> {
        microbatch_limit(limit)?;
        if let Some(id) = table_id {
            microbatch_text(id, 4096, "table_id")?;
        }
        let pool = self.pooled_client().lock().await.primary_only();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection.transaction().await?;
        require_vector_metadata_writer(&tx, VectorMetadataRelation::Queue).await?;
        let rows = tx.query(concat!("select ", microbatch_status_columns!(),
            " from public.maintenance_queue q where($1::text is null or q.table_id=$1) \
             and(q.requested_actions & 6)<>0 and \
             ((q.state in('pending','backoff') and q.next_run_at<=pg_catalog.clock_timestamp()) \
              or(q.state='running' and q.lease_until<=pg_catalog.clock_timestamp())) \
             order by q.priority desc,q.next_run_at,q.updated_at,q.table_id,q.partition_desc limit $2"),
            &[&table_id, &(limit as i64)],
        ).await?;
        let mut candidates = Vec::with_capacity(rows.len());
        for row in rows {
            let status = microbatch_status(&row)?;
            let (version, epoch, definition) =
                microbatch_current(&tx, &status.table_id, &status.partition_desc).await?;
            candidates.push(VectorMicrobatchCandidate {
                status,
                current_source_version: version,
                current_index_epoch: epoch,
                definition,
            });
        }
        tx.commit().await?;
        Ok(candidates)
    }

    /// Atomically recheck each row and its current native definition before
    /// waiting. Waiting catchup has no lease; its CONSO bit can be claimed alone.
    pub async fn claim_vector_microbatch(
        &self,
        owner: &str,
        table_id: Option<&str>,
        claim_limit: usize,
        lease_ttl: Duration,
        policy: &VectorMicrobatchPolicy,
        estimates: &[VectorMicrobatchEstimate],
    ) -> Result<VectorMicrobatchClaimBatch> {
        policy.validate()?;
        microbatch_limit(claim_limit)?;
        microbatch_text(owner, 4096, "owner")?;
        if owner.trim().is_empty() {
            return Err(invalid("empty vector microbatch owner"));
        }
        if let Some(id) = table_id {
            microbatch_text(id, 4096, "table_id")?;
        }
        if estimates.len() > VECTOR_MICROBATCH_LIMIT {
            return Err(invalid("vector microbatch estimate count exceeds 256"));
        }
        for estimate in estimates {
            microbatch_text(&estimate.table_id, 4096, "table_id")?;
            microbatch_text(&estimate.partition_desc, 16384, "partition_desc")?;
        }
        let ttl = lease_seconds(lease_ttl)?;
        let pool = self.pooled_client().lock().await.primary_only();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection.transaction().await?;
        require_vector_metadata_writer(&tx, VectorMetadataRelation::Queue).await?;
        let rows = tx.query(concat!("select ", microbatch_status_columns!(),
            " from public.maintenance_queue q where($1::text is null or q.table_id=$1) \
             and(q.requested_actions & 6)<>0 and \
             ((q.state in('pending','backoff') and q.next_run_at<=pg_catalog.clock_timestamp()) \
              or(q.state='running' and q.lease_until<=pg_catalog.clock_timestamp())) \
             order by q.priority desc,case when q.state='running' then q.lease_until else q.next_run_at end, \
             q.updated_at,q.table_id,q.partition_desc for update of q skip locked limit 256"),
            &[&table_id],
        ).await?;
        let mut batch = VectorMicrobatchClaimBatch::default();
        for row in rows {
            if batch.claims.len() >= claim_limit {
                break;
            }
            let status = microbatch_status(&row)?;
            let (version, epoch, definition) =
                microbatch_current(&tx, &status.table_id, &status.partition_desc).await?;
            let now: DateTime<Utc> = tx
                .query_one("select pg_catalog.clock_timestamp()", &[])
                .await?
                .try_get(0)?;
            let mut matching = estimates.iter().filter(|estimate| {
                estimate.table_id == status.table_id
                    && estimate.partition_desc == status.partition_desc
            });
            let estimate = matching.next();
            let duplicate_estimate = matching.next().is_some();
            let wait = if !duplicate_estimate
                && status
                    .requested_actions
                    .contains(MaintenanceActions::INDEX_CATCHUP)
            {
                microbatch_wait(
                    &status,
                    version,
                    epoch,
                    &definition,
                    estimate,
                    policy,
                    now,
                )
            } else {
                None
            };
            if std::env::var_os("LAKESOUL_VECTOR_WORKER_TRACE").is_some() {
                eprintln!(
                    "VECTOR_MICROBATCH_CLAIM requested={:?} wait_ms={:?} pending_rows={:?} pending_bytes={:?} desired={} completed={} state={:?}",
                    status.requested_actions,
                    wait.map(|wait| wait.as_millis()),
                    estimate.and_then(|estimate| estimate.pending_rows),
                    estimate.and_then(|estimate| estimate.pending_bytes),
                    status.desired_source_version,
                    status.completed_source_version,
                    status.state,
                );
            }
            let mut bits = status.requested_actions.bits() & VECTOR_MICROBATCH_ACTIONS;
            if let Some(wait) = wait {
                batch.waiting_count += 1;
                batch.next_wake = Some(batch.next_wake.map_or(wait, |old| old.min(wait)));
                bits &= !MaintenanceActions::INDEX_CATCHUP.bits();
            }
            if bits == 0 {
                continue;
            }
            let row = tx.query_one(
                "update public.maintenance_queue set state='running',lease_owner=$3, \
                 lease_token=pg_catalog.nextval('public.maintenance_queue_lease_token_seq'::regclass), \
                 lease_until=pg_catalog.clock_timestamp()+($4::double precision*interval '1 second'), \
                 attempts=attempts+1,updated_at=pg_catalog.clock_timestamp() \
                 where table_id=$1 and partition_desc=$2 returning lease_token,lease_until,attempts",
                &[&status.table_id,&status.partition_desc,&owner,&ttl],
            ).await?;
            batch.claims.push(MaintenanceClaim {
                table_id: status.table_id,
                partition_desc: status.partition_desc,
                source_version: status.desired_source_version,
                index_epoch: status.desired_index_epoch,
                actions: MaintenanceActions::from_bits(bits).expect("vector subset"),
                priority: status.priority,
                owner: owner.to_owned(),
                lease_token: row.try_get(0)?,
                lease_until: row.try_get(1)?,
                attempts: row.try_get(2)?,
                progress: status.progress,
            });
        }
        tx.commit().await?;
        Ok(batch)
    }

    /// Vector completion with batching age cleared in the same fenced update
    /// only after successful catchup covers the latest coalesced target.
    pub async fn complete_vector_microbatch_actions(
        &self,
        claim: &MaintenanceClaim,
        completed: MaintenanceActions,
        advance_source: bool,
    ) -> Result<bool> {
        if completed.bits() & !VECTOR_MICROBATCH_ACTIONS != 0
            || completed.bits() & !claim.actions.bits() != 0
            || (advance_source && !completed.contains(MaintenanceActions::INDEX_CATCHUP))
        {
            return Err(invalid("invalid completed microbatch vector action mask"));
        }
        microbatch_text(&claim.table_id, 4096, "table_id")?;
        microbatch_text(&claim.partition_desc, 16384, "partition_desc")?;
        let pool = self.pooled_client().lock().await.primary_only();
        let mut connection = pool.get(QueryType::RW).await?;
        let tx = connection.transaction().await?;
        if !validate_claim_in_transaction(&tx, claim).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        let updated = complete_vector_bits_in_transaction(
            &tx,
            claim,
            completed.bits(),
            advance_source,
        )
        .await?;
        if updated && advance_source {
            // The validated queue row remains locked by this transaction even
            // after the completion update releases its logical lease.
            tx.execute(
                "update public.maintenance_queue set progress=progress-'vector_microbatch_v1' \
                 where table_id=$1 and partition_desc=$2 and desired_source_version<=$3 \
                   and desired_index_epoch<=$4 and(requested_actions & 2)=0",
                &[&claim.table_id,&claim.partition_desc,&claim.source_version,&claim.index_epoch],
            ).await?;
        }
        tx.commit().await?;
        Ok(updated)
    }
}

const VECTOR_MICROBATCH_DEFINITION_BYTES: usize = 64 * 1024;
const VECTOR_MICROBATCH_PROGRESS_BYTES: usize = 256 * 1024;
const VECTOR_MICROBATCH_LIMIT: usize = 256;
const VECTOR_MICROBATCH_KEY: &str = "vector_microbatch_v1";
const VECTOR_MICROBATCH_ACTIONS: i32 = 0b0110;

// The original vector-completion SQL is shared by both entry points; the
// microbatch wrapper additionally clears its root anchor in this transaction.
async fn complete_vector_bits_in_transaction(
    transaction: &Transaction<'_>,
    claim: &MaintenanceClaim,
    completed_bits: i32,
    advance_source: bool,
) -> Result<bool> {
    let update = transaction
        .query_opt(
            "update public.maintenance_queue as q \
         set completed_source_version = case when $8 then \
               greatest(q.completed_source_version, $5) \
             else q.completed_source_version end, \
             completed_index_epoch = case when $8 then \
               greatest(q.completed_index_epoch, $6) \
             else q.completed_index_epoch end, \
             requested_actions = case \
               when q.desired_source_version > $5 or q.desired_index_epoch > $6 \
                 then q.requested_actions \
               else q.requested_actions & ~$7::integer end, \
             state = case \
               when (case when $8 then \
                          greatest(q.completed_source_version, $5) \
                        else q.completed_source_version end) < q.desired_source_version \
                 or (case when $8 then \
                          greatest(q.completed_index_epoch, $6) \
                        else q.completed_index_epoch end) < q.desired_index_epoch \
                 or (q.requested_actions & ~$7::integer) <> 0 \
                 then 'pending' else 'idle' end, \
             lease_owner = null, lease_until = null, attempts = 0, \
             next_run_at = pg_catalog.clock_timestamp(), last_error = null, \
             updated_at = pg_catalog.clock_timestamp() \
         where q.table_id = $1 and q.partition_desc = $2 and q.state = 'running' \
           and q.lease_owner = $3 and q.lease_token = $4 \
           and q.lease_until > pg_catalog.clock_timestamp() \
         returning q.state",
            &[
                &claim.table_id,
                &claim.partition_desc,
                &claim.owner,
                &claim.lease_token,
                &claim.source_version,
                &claim.index_epoch,
                &completed_bits,
                &advance_source,
            ],
        )
        .await?;
    Ok(update.is_some())
}

fn microbatch_text(value: &str, max: usize, name: &str) -> Result<()> {
    if value.len() > max || value.contains('\0') {
        return Err(invalid(format!(
            "vector microbatch {name} exceeds its input budget"
        )));
    }
    Ok(())
}

fn microbatch_limit(limit: usize) -> Result<()> {
    if !(1..=VECTOR_MICROBATCH_LIMIT).contains(&limit) {
        return Err(invalid("vector microbatch limit must be in 1..=256"));
    }
    Ok(())
}

fn microbatch_json_fits(value: &Value, max_bytes: usize) -> bool {
    struct BudgetWriter(usize);
    impl std::io::Write for BudgetWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.checked_sub(bytes.len()).ok_or_else(|| {
                std::io::Error::other("vector metadata JSON budget exceeded")
            })?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut pending = vec![(value, 0usize)];
    let mut nodes = 0usize;
    while let Some((value, depth)) = pending.pop() {
        nodes += 1;
        if depth > 32 || nodes > max_bytes || pending.len() > max_bytes {
            return false;
        }
        match value {
            Value::Array(values) => {
                if values.len() > max_bytes {
                    return false;
                }
                pending.extend(values.iter().map(|v| (v, depth + 1)));
            }
            Value::Object(values) => {
                if values.len() > max_bytes {
                    return false;
                }
                pending.extend(values.values().map(|v| (v, depth + 1)));
            }
            _ => {}
        }
    }
    serde_json::to_writer(BudgetWriter(max_bytes), value).is_ok()
}

fn microbatch_wait(
    status: &MaintenanceStatus,
    current_version: Option<i32>,
    current_epoch: Option<i64>,
    definition: &Value,
    estimate: Option<&VectorMicrobatchEstimate>,
    policy: &VectorMicrobatchPolicy,
    now: DateTime<Utc>,
) -> Option<Duration> {
    if !definition.is_object()
        || current_version != Some(status.desired_source_version)
        || current_epoch != Some(status.desired_index_epoch)
        || !microbatch_json_fits(definition, VECTOR_MICROBATCH_DEFINITION_BYTES)
    {
        return None;
    }
    if estimate.is_none() && (policy.min_rows.is_some() || policy.min_bytes.is_some()) {
        return None;
    }
    if let Some(estimate) = estimate {
        if estimate.source_version != status.desired_source_version
            || estimate.index_epoch != status.desired_index_epoch
            || !microbatch_json_fits(
                &estimate.definition,
                VECTOR_MICROBATCH_DEFINITION_BYTES,
            )
            || &estimate.definition != definition
        {
            return None;
        }
        // Unknown for an enabled trigger executes, even when a different
        // trigger has a known value below threshold.
        let rows = match policy.min_rows {
            Some(minimum) => Some((estimate.pending_rows?, minimum)),
            None => None,
        };
        let bytes = match policy.min_bytes {
            Some(minimum) => Some((estimate.pending_bytes?, minimum)),
            None => None,
        };
        if rows.is_some_and(|(value, min)| value >= min)
            || bytes.is_some_and(|(value, min)| value >= min)
        {
            return None;
        }
    }
    let anchor = status.progress.get(VECTOR_MICROBATCH_KEY)?;
    if anchor.get("table_id")?.as_str()? != status.table_id
        || anchor.get("partition_desc")?.as_str()? != status.partition_desc
        || anchor.get("index_epoch")?.as_i64()? != status.desired_index_epoch
        || anchor.get("definition")? != definition
        || anchor.get("first_source_version")?.as_i64()? < 0
        || anchor.get("first_source_version")?.as_i64()?
            > i64::from(status.desired_source_version)
    {
        return None;
    }
    let start = DateTime::parse_from_rfc3339(anchor.get("pending_since_db")?.as_str()?)
        .ok()?
        .with_timezone(&Utc);
    // An unknown clock discontinuity cannot create a new delaying window.
    if start > now {
        return None;
    }
    let deadline =
        start.checked_add_signed(chrono::Duration::from_std(policy.max_wait).ok()?)?;
    let wait = deadline.signed_duration_since(now).to_std().ok()?;
    (!wait.is_zero()).then_some(wait.max(Duration::from_millis(1)))
}

fn microbatch_epoch(definition: &Value) -> Option<i64> {
    if !definition.is_object() {
        return None;
    }
    let value = definition.get("properties")?;
    if !value.is_object() {
        return None;
    }
    let epoch = match value.get("vector_index_epoch") {
        None => 0,
        Some(Value::String(raw)) => raw.parse().ok()?,
        Some(value) => value.as_i64()?,
    };
    (epoch >= 0).then_some(epoch)
}

fn microbatch_status(row: &tokio_postgres::Row) -> Result<MaintenanceStatus> {
    let bits: i32 = row.try_get("requested_actions")?;
    let progress: Value = row.try_get("progress")?;
    let progress = if microbatch_json_fits(&progress, VECTOR_MICROBATCH_PROGRESS_BYTES) {
        progress
    } else {
        serde_json::json!({"targets":{}})
    };
    Ok(MaintenanceStatus {
        table_id: row.try_get("table_id")?,
        partition_desc: row.try_get("partition_desc")?,
        desired_source_version: row.try_get("desired_source_version")?,
        completed_source_version: row.try_get("completed_source_version")?,
        desired_index_epoch: row.try_get("desired_index_epoch")?,
        completed_index_epoch: row.try_get("completed_index_epoch")?,
        requested_actions: MaintenanceActions::from_bits(bits)
            .ok_or_else(|| invalid("invalid vector queue actions"))?,
        state: MaintenanceState::parse(&row.try_get::<_, String>("state")?)?,
        priority: row.try_get("priority")?,
        lease_owner: row.try_get("lease_owner")?,
        lease_token: row.try_get("lease_token")?,
        lease_until: row.try_get("lease_until")?,
        attempts: row.try_get("attempts")?,
        next_run_at: row.try_get("next_run_at")?,
        last_error: row.try_get("last_error")?,
        progress,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

async fn microbatch_current(
    tx: &Transaction<'_>,
    table_id: &str,
    partition: &str,
) -> Result<(Option<i32>, Option<i64>, Value)> {
    let row = tx
        .query_opt(
            concat!(
                "select source_version,case when octet_length(definition::text)<=65536 \
           then definition end as definition from( \
         select (select version from public.partition_info where table_id=t.table_id \
         and partition_desc=$2 order by version desc limit 1) as source_version, ",
                microbatch_definition_sql!(),
                " as definition from public.table_info t where t.table_id=$1) native"
            ),
            &[&table_id, &partition],
        )
        .await?;
    let Some(row) = row else {
        return Ok((None, None, Value::Null));
    };
    let definition: Option<Value> = row.try_get("definition")?;
    let definition = definition
        .filter(|value| {
            value.is_object()
                && microbatch_json_fits(value, VECTOR_MICROBATCH_DEFINITION_BYTES)
        })
        .unwrap_or(Value::Null);
    let epoch = microbatch_epoch(&definition);
    let definition = if epoch.is_some() {
        definition
    } else {
        Value::Null
    };
    Ok((row.try_get("source_version")?, epoch, definition))
}

/// Enqueue in the caller's publication transaction.
///
/// A repeated request only raises desired versions/epochs and ORs actions.
/// Enqueueing during a running claim leaves that lease intact; completion then
/// detects the dirty target/action mask and schedules another pass.
pub async fn enqueue_in_transaction(
    transaction: &Transaction<'_>,
    request: &MaintenanceRequest,
) -> Result<()> {
    request.validate()?;
    require_vector_metadata_writer(transaction, VectorMetadataRelation::Queue).await?;
    transaction
        .execute(
            "insert into public.maintenance_queue \
             (table_id, partition_desc, desired_source_version, desired_index_epoch, \
              requested_actions, state, priority, next_run_at, progress) \
             values ($1, $2, $3, $4, $5, 'pending', $6, pg_catalog.clock_timestamp(), \
                     '{\"targets\": {}}'::pg_catalog.jsonb) \
             on conflict (table_id, partition_desc) do update set \
                 desired_source_version = greatest(maintenance_queue.desired_source_version, \
                                                   excluded.desired_source_version), \
                 desired_index_epoch = greatest(maintenance_queue.desired_index_epoch, \
                                                excluded.desired_index_epoch), \
                 requested_actions = maintenance_queue.requested_actions | excluded.requested_actions, \
                 state = case when maintenance_queue.state = 'running' then 'running' else 'pending' end, \
                 priority = greatest(maintenance_queue.priority, excluded.priority), \
                 next_run_at = case when maintenance_queue.state = 'running' \
                                    then maintenance_queue.next_run_at else pg_catalog.clock_timestamp() end, \
                 attempts = case when maintenance_queue.state = 'running' \
                                 then maintenance_queue.attempts else 0 end, \
                 last_error = case when maintenance_queue.state = 'running' \
                                   then maintenance_queue.last_error else null end, \
                 updated_at = pg_catalog.clock_timestamp()",
            &[
                &request.table_id,
                &request.partition_desc,
                &request.desired_source_version,
                &request.desired_index_epoch,
                &request.actions.bits(),
                &request.priority,
            ],
        )
        .await?;
    Ok(())
}

/// Lock and validate a claim inside a caller transaction.
///
/// Holding the row lock prevents an expired lease from being reclaimed until
/// the caller commits or rolls back its joint publication transaction. Callers
/// should also require `complete_in_transaction` to return true before commit.
pub async fn validate_claim_in_transaction(
    transaction: &Transaction<'_>,
    claim: &MaintenanceClaim,
) -> Result<bool> {
    require_vector_metadata_writer(transaction, VectorMetadataRelation::Queue).await?;
    let row = transaction
        .query_opt(
            "select 1 from public.maintenance_queue \
             where table_id = $1 and partition_desc = $2 and state = 'running' \
               and lease_owner = $3 and lease_token = $4 \
             for update",
            &[
                &claim.table_id,
                &claim.partition_desc,
                &claim.owner,
                &claim.lease_token,
            ],
        )
        .await?;
    if row.is_none() {
        return Ok(false);
    }
    // Check server time after any wait for the row lock, rather than trusting
    // an expiry predicate evaluated before a blocking lock acquisition.
    let row = transaction
        .query_one(
            "select lease_until > pg_catalog.clock_timestamp() from public.maintenance_queue \
             where table_id = $1 and partition_desc = $2",
            &[&claim.table_id, &claim.partition_desc],
        )
        .await?;
    Ok(row.get(0))
}

/// Replace one target-scoped progress receipt inside a caller transaction.
///
/// `progress` must be a JSON object. Replacing the object lets the executor
/// deliberately retire completed steps by omitting them; the reserved `staging`
/// array is merged from the current receipt so later progress writers cannot
/// discard in-flight output protection. Receipts for other targets stay intact.
pub async fn record_progress_in_transaction(
    transaction: &Transaction<'_>,
    claim: &MaintenanceClaim,
    progress: &Value,
) -> Result<bool> {
    if !progress.is_object() {
        return Err(invalid(
            "maintenance progress receipt must be a JSON object",
        ));
    }
    if !validate_claim_in_transaction(transaction, claim).await? {
        return Ok(false);
    }
    let target_key = claim.target_key();
    let current: Value = transaction
        .query_one(
            "select progress from public.maintenance_queue where table_id = $1 and partition_desc = $2",
            &[&claim.table_id, &claim.partition_desc],
        )
        .await?
        .get(0);
    let current_staging = current
        .get("targets")
        .and_then(Value::as_object)
        .and_then(|targets| targets.get(&target_key))
        .and_then(Value::as_object)
        .and_then(|receipt| receipt.get("staging"));
    if current_staging.is_some_and(|staging| !staging.is_array()) {
        return Err(invalid("stored index staging receipt must be a JSON array"));
    }
    let mut progress = progress.clone();
    let receipt = progress.as_object_mut().expect("validated progress object");
    let incoming_staging = receipt.get("staging");
    if incoming_staging.is_some_and(|staging| !staging.is_array()) {
        return Err(invalid("index staging receipt must be a JSON array"));
    }
    let mut staging = current_staging
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if let Some(incoming) = incoming_staging.and_then(Value::as_array) {
        for descriptor in incoming {
            if !staging.contains(descriptor) {
                staging.push(descriptor.clone());
            }
        }
    }
    if !staging.is_empty() || incoming_staging.is_some() {
        receipt.insert("staging".to_string(), Value::Array(staging));
    }
    let updated = transaction
        .execute(
            "update public.maintenance_queue \
             set progress = pg_catalog.jsonb_set( \
                 coalesce(progress, '{\"targets\": {}}'::pg_catalog.jsonb), \
                 ARRAY['targets', $5]::pg_catalog.text[], $6::pg_catalog.jsonb, true), \
                 updated_at = pg_catalog.clock_timestamp() \
             where table_id = $1 and partition_desc = $2 and state = 'running' \
               and lease_owner = $3 and lease_token = $4 \
               and lease_until > pg_catalog.clock_timestamp()",
            &[
                &claim.table_id,
                &claim.partition_desc,
                &claim.owner,
                &claim.lease_token,
                &target_key,
                &progress,
            ],
        )
        .await?;
    Ok(updated == 1)
}

/// Complete a claim in the caller's transaction, for atomic publication.
///
/// A `false` result means the claim expired or was fenced; the caller must not
/// commit data publication in that transaction.
pub async fn complete_in_transaction(
    transaction: &Transaction<'_>,
    claim: &MaintenanceClaim,
) -> Result<bool> {
    if !validate_claim_in_transaction(transaction, claim).await? {
        return Ok(false);
    }
    let source_version = claim.source_version;
    let index_epoch = claim.index_epoch;
    let actions = claim.actions.bits();
    let row = transaction
        .query_opt(
            "update public.maintenance_queue as q \
             set completed_source_version = greatest(q.completed_source_version, $5), \
                 completed_index_epoch = greatest(q.completed_index_epoch, $6), \
                 requested_actions = case \
                     when q.desired_source_version > $5 or q.desired_index_epoch > $6 \
                         then q.requested_actions \
                     else q.requested_actions & ~$7::integer \
                 end, \
                 state = case \
                     when q.desired_source_version > $5 or q.desired_index_epoch > $6 \
                       or (case when q.desired_source_version > $5 or q.desired_index_epoch > $6 \
                                then q.requested_actions \
                                else q.requested_actions & ~$7::integer end) <> 0 \
                         then 'pending' else 'idle' end, \
                 lease_owner = null, \
                 lease_until = null, \
                 attempts = 0, \
                 next_run_at = pg_catalog.clock_timestamp(), \
                 last_error = null, \
                 updated_at = pg_catalog.clock_timestamp() \
             where q.table_id = $1 and q.partition_desc = $2 and q.state = 'running' \
               and q.lease_owner = $3 and q.lease_token = $4 \
               and q.lease_until > pg_catalog.clock_timestamp() \
             returning q.state",
            &[
                &claim.table_id,
                &claim.partition_desc,
                &claim.owner,
                &claim.lease_token,
                &source_version,
                &index_epoch,
                &actions,
            ],
        )
        .await?;
    Ok(row.is_some())
}

async fn lock_staging_lease_visibility(
    transaction: &Transaction<'_>,
    table_id: &str,
    partition_desc: &str,
    exclusive: bool,
) -> Result<()> {
    let key = format!(
        "lakesoul:maintenance:lease:{}:{table_id}:{partition_desc}",
        table_id.len()
    );
    let sql = if exclusive {
        "select pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended($1,73409521))"
    } else {
        "select pg_catalog.pg_advisory_xact_lock_shared(pg_catalog.hashtextextended($1,73409521))"
    };
    transaction.query_one(sql, &[&key]).await?;
    Ok(())
}

/// Read active staging namespaces while the caller holds the index-prefix lock.
///
/// Legacy databases without the queue have no staged artifacts. Queue rows are
/// deliberately not row-locked. A per-partition advisory lock first waits for
/// pending heartbeat commits; the next READ COMMITTED statement observes their
/// extension before testing expiry. Publishers still validate their final fence.
pub(crate) async fn active_staging_prefixes_in_transaction(
    transaction: &Transaction<'_>,
    index_prefix: &str,
) -> Result<Vec<String>> {
    let installed: bool = transaction
        .query_one(
            "select pg_catalog.to_regclass('public.maintenance_queue') is not null",
            &[],
        )
        .await?
        .get(0);
    if !installed {
        return Ok(Vec::new());
    }
    require_vector_metadata_writer(transaction, VectorMetadataRelation::Queue).await?;
    let index_prefix = crate::index_catalog::normalize_index_prefix(index_prefix);
    // Do not filter expiry before locking: an in-flight heartbeat may have
    // extended a lease that the old committed row still reports as expired.
    let owners = transaction.query(
        "select distinct q.table_id,q.partition_desc from public.maintenance_queue q \
         cross join lateral pg_catalog.jsonb_each(case when pg_catalog.jsonb_typeof(q.progress->'targets')='object' \
           then q.progress->'targets' else '{}'::pg_catalog.jsonb end) receipt \
         cross join lateral pg_catalog.jsonb_array_elements(case when pg_catalog.jsonb_typeof(receipt.value->'staging')='array' \
           then receipt.value->'staging' else '[]'::pg_catalog.jsonb end) artifact(descriptor) \
         where artifact.descriptor->>'index_prefix'=$1 order by q.table_id,q.partition_desc",
        &[&index_prefix],
    ).await?;
    for owner in owners {
        let table_id: String = owner.get(0);
        let partition_desc: String = owner.get(1);
        lock_staging_lease_visibility(transaction, &table_id, &partition_desc, true)
            .await?;
    }
    let rows = transaction
        .query(
            "select artifact.descriptor, q.lease_token::pg_catalog.text \
             from public.maintenance_queue q \
             cross join lateral pg_catalog.jsonb_each( \
                 case when pg_catalog.jsonb_typeof(q.progress->'targets') = 'object' \
                      then q.progress->'targets' else '{}'::pg_catalog.jsonb end) receipt \
             cross join lateral pg_catalog.jsonb_array_elements( \
                 case when pg_catalog.jsonb_typeof(receipt.value->'staging') = 'array' \
                      then receipt.value->'staging' else '[]'::pg_catalog.jsonb end) artifact(descriptor) \
             where q.state = 'running' and q.lease_until > pg_catalog.clock_timestamp() \
               and artifact.descriptor->>'index_prefix' = $1",
            &[&index_prefix],
        )
        .await?;
    let mut prefixes = Vec::new();
    for row in rows {
        // Parse every descriptor matching this exact prefix before comparing
        // tokens. A malformed matching descriptor aborts cleanup, even if its
        // token is stale; opaque progress for other prefixes grants no pin.
        let artifact: StagedIndexArtifact = serde_json::from_value(row.get(0))?;
        artifact.validate()?;
        let current_token: String = row.get(1);
        if artifact.lease_token == current_token {
            prefixes.push(artifact.relative_prefix);
        }
    }
    prefixes.sort_unstable();
    prefixes.dedup();
    Ok(prefixes)
}

fn staging_index_prefix(prefix: &str) -> Result<String> {
    let prefix = crate::index_catalog::normalize_index_prefix(prefix);
    if prefix.is_empty()
        || prefix.starts_with("//")
        || prefix.contains("://")
        || prefix.contains('\\')
        || prefix.chars().any(char::is_control)
        || prefix
            .trim_start_matches('/')
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(invalid("invalid index staging catalog prefix"));
    }
    Ok(prefix)
}

fn staging_relative_prefix(prefix: &str) -> Result<String> {
    let prefix = prefix.trim_end_matches('/');
    if !prefix.starts_with("_builds/")
        || prefix.contains(':')
        || prefix.contains('\\')
        || prefix.chars().any(char::is_control)
        || prefix
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(invalid(
            "index staging prefix must be a relative _builds/<name> namespace",
        ));
    }
    Ok(prefix.to_string())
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

    #[test]
    fn action_masks_reject_unknown_bits_and_empty_work() {
        assert_eq!(
            MaintenanceActions::DATA_COMPACT | MaintenanceActions::INDEX_CATCHUP,
            MaintenanceActions::from_bits(0b0011).unwrap()
        );
        assert_eq!(
            MaintenanceActions::from_bits(0b1_0000).unwrap(),
            MaintenanceActions::TEXT_CATCHUP
        );
        assert!(MaintenanceActions::from_bits(0b10_0000).is_none());
        assert!(MaintenanceActions::from_bits(-1).is_none());
        assert!(
            MaintenanceRequest::new("t", "p", -1, -1, MaintenanceActions::default(), 0)
                .is_err()
        );
    }

    #[test]
    fn staging_prefixes_are_canonical_and_confined_to_builds() {
        assert_eq!(
            staging_index_prefix("s3://bucket/table/_vector_index/v/p/0/").unwrap(),
            "table/_vector_index/v/p/0"
        );
        assert_eq!(
            staging_relative_prefix("_builds/lease-19/bucket-0/").unwrap(),
            "_builds/lease-19/bucket-0"
        );
        for prefix in [
            "",
            "_builds",
            "_builds/",
            "/_builds/x",
            "_builds/../x",
            "_builds/./x",
            "_builds//x",
            "_builds/x/../../outside",
            "_builds/x\\outside",
            "_builds/file://outside",
            "s3://bucket/_builds/x",
            "_builds/x\nother",
            "_builds/x\0other",
        ] {
            assert!(staging_relative_prefix(prefix).is_err(), "{prefix:?}");
        }
        for prefix in [
            "",
            "/",
            "../outside",
            "table/../outside",
            "https://bucket/path",
            "table\nother",
        ] {
            assert!(staging_index_prefix(prefix).is_err(), "{prefix:?}");
        }
    }

    #[test]
    fn staging_tokens_preserve_bigint_precision_and_require_json_strings() {
        let artifact = StagedIndexArtifact {
            index_prefix: "table/index".into(),
            relative_prefix: "_builds/run".into(),
            lease_token: i64::MAX.to_string(),
        };
        artifact.validate().unwrap();
        let value = serde_json::to_value(&artifact).unwrap();
        assert_eq!(value["lease_token"], i64::MAX.to_string());
        assert_eq!(
            serde_json::from_value::<StagedIndexArtifact>(value.clone()).unwrap(),
            artifact
        );
        let mut malformed = value;
        malformed["lease_token"] = serde_json::json!(i64::MAX);
        assert!(serde_json::from_value::<StagedIndexArtifact>(malformed).is_err());
        for token in ["0", "-1", "+1", "01", "9223372036854775808"] {
            assert!(
                StagedIndexArtifact {
                    lease_token: token.into(),
                    ..artifact.clone()
                }
                .validate()
                .is_err()
            );
        }
    }

    #[test]
    fn progress_keys_include_both_captured_target_dimensions() {
        assert_eq!(progress_target_key(-1, -1), "v-1:e-1");
        assert_ne!(progress_target_key(4, 8), progress_target_key(5, 8));
        assert_ne!(progress_target_key(4, 8), progress_target_key(4, 9));
    }
}
