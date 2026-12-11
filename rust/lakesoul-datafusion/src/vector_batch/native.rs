// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Snapshot-bound batch engine shared by SQL, pgwire and Python. Windows use
//! one immutable metadata view and a renewable read lease, never newer shards.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

use arrow::datatypes::{DataType, Schema};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionState;
use futures::{StreamExt, TryStreamExt};
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_io::pk_locator::{PrefixMatch, VectorBlockSource};
use lakesoul_io::vector::search::{
    LoadedShard, VectorHit, VectorShardIdentity, load_typed_shard_with_strategy,
};
use lakesoul_metadata::error::LakeSoulMetaDataError;
use lakesoul_metadata::index_catalog::{
    IndexCommitView, IndexReadLeaseGuard, VectorCatalog, VectorSegmentEntry,
};
use lakesoul_metadata::transfusion::DataFileInfo;
use lakesoul_vector::rabitq::segment::IndexHeader;
use lakesoul_vector::{IndexKey, SegmentEntry};
use object_store::ObjectStore;
use object_store::path::Path;
use rootcause::compat::boxed_error::IntoBoxedError;
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

use crate::datasource::table_provider::LakeSoulTableProvider;

pub const DEFAULT_WORK_MEMORY: usize = 128 * 1024 * 1024;
pub const MAX_BATCH_QUERIES: usize = 65_536;
pub const MAX_BATCH_INPUT_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_QUERY_WINDOW: usize = 256;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeBatchOptions {
    pub top_k: usize,
    pub nprobe: usize,
    pub exact: bool,
    pub exact_overfetch: usize,
    /// Zero selects the bounded process default.
    pub parallelism: usize,
    /// Concurrent object-source opens; always bounded by the server cap.
    pub io_concurrency: usize,
    /// Transient memory; L1/L2 caches have separate budgets.
    pub memory_bytes: usize,
}

impl Default for NativeBatchOptions {
    fn default() -> Self {
        Self {
            top_k: 10,
            nprobe: 64,
            exact: false,
            exact_overfetch: 2,
            parallelism: 0,
            io_concurrency: 8,
            memory_bytes: DEFAULT_WORK_MEMORY,
        }
    }
}

impl NativeBatchOptions {
    pub fn validate(&self) -> Result<()> {
        if self.top_k == 0 || self.nprobe == 0 || self.exact_overfetch == 0 {
            return Err(DataFusionError::Plan(
                "top_k, nprobe and exact_overfetch must be positive".into(),
            ));
        }
        if self.memory_bytes == 0 || self.memory_bytes > DEFAULT_WORK_MEMORY {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "native batch work memory must be between 1 and {DEFAULT_WORK_MEMORY} bytes"
            )));
        }
        if !(1..=64).contains(&self.io_concurrency) {
            return Err(DataFusionError::Plan(
                "batch io_concurrency must be between 1 and 64".into(),
            ));
        }
        self.candidates()?;
        Ok(())
    }
    pub fn candidates(&self) -> Result<usize> {
        self.top_k
            .checked_mul(if self.exact { self.exact_overfetch } else { 1 })
            .ok_or_else(|| DataFusionError::Plan("batch candidate count overflow".into()))
    }
    pub fn effective_parallelism(&self) -> usize {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        if self.parallelism == 0 {
            cores
        } else {
            self.parallelism.min(cores)
        }
        .max(1)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NativeBatchHit {
    pub id: i64,
    pub distance: f64,
}

/// Serializable physical work; stores and credentials never enter this type.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeBatchShardDescriptor {
    pub index_prefix: String,
    pub commit_id: i64,
    pub generation: u64,
    pub version: u64,
    pub header: Vec<u8>,
    pub segments: Vec<SegmentEntry>,
    pub files: Vec<String>,
    /// Commit-level index coverage as `(path, birth_version)`, once per shard.
    /// Kept out of the per-segment descriptors so cloning one shard for a
    /// query stays O(files) instead of O(segments x files).
    #[serde(default)]
    pub coverage: Vec<(String, u64)>,
    /// Index mutation chain head for this commit. Native batch loads the
    /// mutation state so delta-only commits stay on the fast path instead of
    /// falling back to the legacy scan.
    #[serde(default)]
    pub mutation_head: Option<String>,
    #[serde(default)]
    pub mutation_records: u32,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeBatchSnapshotDescriptor {
    pub table_id: String,
    pub table_path: String,
    pub column: String,
    pub epoch: u64,
    pub dim: usize,
    pub metric: String,
    pub schema: Schema,
    pub partitions: Vec<(String, i32)>,
    pub shards: Vec<NativeBatchShardDescriptor>,
    /// Internal parent request token; never supplied through SQL arguments.
    #[serde(default)]
    pub read_lease_id: Option<String>,
}

#[derive(Debug, Default)]
pub struct NativeBatchMetrics {
    pub windows: AtomicU64,
    pub queries: AtomicU64,
    pub shard_probes: AtomicU64,
    pub rerank_blocks: AtomicU64,
    pub cluster_loads: AtomicU64,
    pub shared_block_reuses: AtomicU64,
    pub peak_workers: AtomicU64,
}

pub struct NativeBatchSnapshot {
    descriptor: NativeBatchSnapshotDescriptor,
    store: Arc<dyn ObjectStore>,
    lease: Arc<IndexReadLeaseGuard>,
    key_kind: u64,
    loaded: Vec<OnceCell<LoadedShard>>,
    pub metrics: NativeBatchMetrics,
}
impl std::fmt::Debug for NativeBatchSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeBatchSnapshot")
            .field("table_id", &self.descriptor.table_id)
            .field("epoch", &self.descriptor.epoch)
            .field("shards", &self.descriptor.shards.len())
            .finish()
    }
}
fn metadata_error(error: LakeSoulMetaDataError) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}
fn cancelled(cancel: &AtomicBool) -> Result<()> {
    if cancel.load(Ordering::Acquire) {
        Err(DataFusionError::Execution(
            "native vector batch cancelled".into(),
        ))
    } else {
        Ok(())
    }
}
async fn cancellation_requested(cancel: &AtomicBool) {
    while !cancel.load(Ordering::Acquire) {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}
fn normalized_metric(metric: &str) -> Result<&'static str> {
    match metric.to_ascii_uppercase().as_str() {
        "L2" => Ok("L2"),
        "IP" | "INNERPRODUCT" => Ok("IP"),
        _ => Err(DataFusionError::Plan(format!(
            "unsupported batch metric {metric:?}"
        ))),
    }
}
fn object_identity(file: &str) -> String {
    if let Ok(url) = url::Url::parse(file) {
        format!("{}{}", url.host_str().unwrap_or(""), url.path())
    } else {
        file.to_string()
    }
}
/// Equality, not subset coverage: extra superseded files could expose stale
/// rows on an index-only path. Keep partition directories in the identity.
/// Both the previous and the new segments may carry the file list: delta
/// commits record the cumulative coverage once at commit level and leave the
/// per-segment copies empty. Prefer that list so the check is O(files) instead
/// of O(segments x files) — long upsert streams add data files, and expanding
/// the shard-wide list into every segment descriptor made each query slower as
/// the file count grew.
fn validate_coverage(
    active: &[String],
    coverage: &[(String, u64)],
) -> Result<()> {
    let active: HashSet<_> = active.iter().map(|f| object_identity(f)).collect();
    let covered: HashSet<_> = coverage
        .iter()
        .map(|(path, _)| object_identity(path))
        .collect();
    if active.is_empty() || covered != active {
        return Err(DataFusionError::NotImplemented(
            "native SQL batch needs an index whose recorded file set exactly matches the snapshot; rebuild the index".into()));
    }
    Ok(())
}

/// Cache key of a prepared native batch snapshot.
fn batch_snapshot_cache_key(
    heads: &lakesoul_metadata::VectorBatchHeads,
    column: &str,
) -> String {
    let mut key = String::with_capacity(256);
    key.push_str(&heads.table_id);
    key.push('\u{0}');
    key.push_str(column);
    key.push('\u{0}');
    key.push_str(&heads.table_path);
    key.push('\u{0}');
    key.push_str(&heads.schema_identity);
    key.push('\u{0}');
    key.push_str(&heads.epoch.to_string());
    key.push('\u{0}');
    for (desc, version) in &heads.partitions {
        key.push_str(desc);
        key.push('=');
        key.push_str(&version.to_string());
        key.push(',');
    }
    key.push('\u{0}');
    for (prefix, shard) in &heads.shards {
        key.push_str(prefix);
        key.push('#');
        key.push_str(&shard.commit_id.to_string());
        key.push(':');
        key.push_str(&shard.generation.to_string());
        key.push(':');
        key.push_str(&shard.version.to_string());
        key.push(':');
        key.push_str(&shard.mutation_records.to_string());
        key.push(':');
        key.push_str(shard.mutation_head.as_deref().unwrap_or(""));
        key.push(',');
    }
    key
}

/// Prepared snapshots are immutable for one head token, so a burst of queries
/// at the same data/index version reuses one metadata/capture/lease setup
/// instead of paying it per call. Entries are few and bounded; a lease renewal
/// failure or an unmatchable key simply falls back to a fresh prepare.
const BATCH_SNAPSHOT_CACHE_ENTRIES: usize = 2;

static BATCH_SNAPSHOT_CACHE: LazyLock<Mutex<Vec<(String, String, Arc<NativeBatchSnapshot>)>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

fn cached_batch_snapshot(table_id: &str, key: &str) -> Option<Arc<NativeBatchSnapshot>> {
    let cache = BATCH_SNAPSHOT_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let entry = cache
        .iter()
        .find(|(cached_table, cached_key, _)| {
            cached_table == table_id && cached_key == key
        })?;
    let snapshot = Arc::clone(&entry.2);
    drop(cache);
    if snapshot.lease.ensure_valid().is_err() {
        return None;
    }
    Some(snapshot)
}

fn remember_batch_snapshot(table_id: &str, key: &str, snapshot: Arc<NativeBatchSnapshot>) {
    let mut cache = BATCH_SNAPSHOT_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    cache.retain(|(cached_table, cached_key, _)| {
        !(cached_table == table_id && cached_key == key)
    });
    cache.push((table_id.to_string(), key.to_string(), snapshot));
    while cache.len() > BATCH_SNAPSHOT_CACHE_ENTRIES {
        cache.remove(0);
    }
}

/// Group the coherent metadata view by logical partition and bucket. Append
/// files in snapshot order so merge/file precedence is independent of paths.
fn snapshot_shard_files(
    table_root: &str,
    files: &[DataFileInfo],
    column: &str,
) -> Result<Vec<(String, Option<String>, Vec<String>)>> {
    let mut groups: BTreeMap<(String, u32), Vec<String>> = BTreeMap::new();
    for file in files {
        let bucket_id = file
            .bucket_id
            .and_then(|bucket| u32::try_from(bucket).ok())
            .or_else(|| lakesoul_io::helpers::extract_hash_bucket_id(&file.path))
            .ok_or_else(|| {
                DataFusionError::NotImplemented(
                    "batch files need hash bucket identities".into(),
                )
            })?;
        groups
            .entry((file.partition_desc.clone(), bucket_id))
            .or_default()
            .push(file.path.clone());
    }
    let mut shards = groups
        .into_iter()
        .map(|((partition_desc, bucket_id), files)| {
            let identity = VectorShardIdentity {
                table_root: table_root.to_string(),
                partition_desc,
                bucket_id,
            };
            let canonical = identity
                .prefix_for_column(column)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
            // A partition whose index was built by the file-derived layout
            // (Python writes one directory per data partition) lives under
            // `<root>/<partition>/_vector_index/...`, not under the canonical
            // `<root>/_vector_index/.../<partition>`.  Keep both candidates so
            // the batch snapshot resolves whichever layout is committed.
            let legacy = identity.legacy_prefix_for_column(column).ok();
            Ok((canonical, legacy, files))
        })
        .collect::<Result<Vec<_>>>()?;
    shards.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(shards)
}

impl NativeBatchSnapshot {
    pub async fn prepare(
        provider: &LakeSoulTableProvider,
        state: &SessionState,
        column: &str,
        metric: &str,
    ) -> Result<Arc<Self>> {
        if provider.read_snapshot.is_some()
            || crate::write_mode::LakeSoulFixedSnapshot::from_session(state).is_some()
        {
            return Err(DataFusionError::NotImplemented(
                "native vector batch does not support time-travel views".into(),
            ));
        }
        if provider.has_custom_merge_operators() {
            return Err(DataFusionError::NotImplemented(
                "native vector batch does not override custom LakeSoul merge semantics"
                    .into(),
            ));
        }
        if provider.primary_keys != ["id"]
            || provider.logical_schema.field_with_name("id")?.data_type()
                != &DataType::Int64
        {
            return Err(DataFusionError::NotImplemented(
                "native SQL batch requires one Int64 primary key named id".into(),
            ));
        }
        if !provider.io_config.cdc_column().is_empty() {
            return Err(DataFusionError::NotImplemented(
                "native SQL batch requires a table without a CDC change column".into(),
            ));
        }
        let path = provider
            .listing_table_paths
            .first()
            .ok_or_else(|| DataFusionError::Plan("target table has no path".into()))?;
        let store = state.runtime_env().object_store(path.object_store())?;
        let catalog = provider.client.vector_index_catalog();
        // Cheap current-head read first: a burst of queries at one data/index
        // version reuses the prepared snapshot instead of re-reading the full
        // segment/file metadata and re-acquiring the read lease per call.
        let heads = provider
            .client
            .vector_batch_heads(&provider.table_info.table_id)
            .await
            .map_err(metadata_error)?
            .ok_or_else(|| {
                DataFusionError::Execution("batch target no longer exists".into())
            })?;
        if !heads.available {
            return Err(DataFusionError::Execution(
                "target vector index is unavailable".into(),
            ));
        }
        // Only cache layouts whose shards are visible under the canonical
        // prefix: a legacy file-derived layout would not be represented in the
        // head token, so a cache hit could outlive a maintenance publication
        // without any data-version change to invalidate it.
        let cacheable = !heads.shards.is_empty();
        let cache_key = batch_snapshot_cache_key(&heads, column);
        if cacheable
            && let Some(snapshot) =
                cached_batch_snapshot(&heads.table_id, &cache_key)
        {
            return Ok(snapshot);
        }
        for attempt in 0..3 {
            let metadata = provider
                .client
                .vector_batch_metadata(&provider.table_info.table_id)
                .await
                .map_err(metadata_error)?
                .ok_or_else(|| {
                    DataFusionError::Execution("batch target no longer exists".into())
                })?;
            if metadata.table_info.table_schema != provider.table_info.table_schema
                || metadata.table_info.table_schema_arrow_ipc
                    != provider.table_info.table_schema_arrow_ipc
                || metadata.table_info.table_schema_arrow_ipc_json_hash
                    != provider.table_info.table_schema_arrow_ipc_json_hash
                || metadata.table_info.table_path != provider.table_info.table_path
                || metadata.table_info.partitions != provider.table_info.partitions
            {
                return Err(DataFusionError::Execution("target schema/location changed after planning; retry batch statement".into()));
            }
            let fresh_properties: crate::catalog::LakeSoulTableProperty =
                serde_json::from_str(&metadata.table_info.properties).map_err(
                    |error| {
                        DataFusionError::Execution(format!(
                            "invalid table properties: {error}"
                        ))
                    },
                )?;
            if fresh_properties
                .cdc_change_column
                .as_deref()
                .is_some_and(|column| !column.is_empty())
            {
                return Err(DataFusionError::NotImplemented(
                    "native SQL batch requires a snapshot without CDC".into(),
                ));
            }
            if !crate::vector_index::vector_index_available(
                &metadata.table_info.properties,
            ) {
                return Err(DataFusionError::Execution(
                    "target vector index is unavailable".into(),
                ));
            }
            let configs = crate::vector_index::parse_vector_index_from_table_properties(
                &metadata.table_info.properties,
            )
            .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
            let config =
                configs.iter().find(|c| c.column == column).ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "column {column:?} has no vector index"
                    ))
                })?;
            let index_metric = normalized_metric(&config.params.metric)?;
            if !metric.eq_ignore_ascii_case("auto")
                && normalized_metric(metric)? != index_metric
            {
                return Err(DataFusionError::Plan(
                    "batch metric does not match target index".into(),
                ));
            }
            let groups = snapshot_shard_files(
                &metadata.table_info.table_path,
                &metadata.data_files,
                column,
            )?;
            let mut shards = Vec::with_capacity(groups.len());
            for (canonical, legacy, files) in groups {
                let resolved = if metadata.index_views.contains_key(&canonical) {
                    canonical
                } else if let Some(legacy) =
                    legacy.filter(|legacy| metadata.index_views.contains_key(legacy))
                {
                    legacy
                } else {
                    return Err(DataFusionError::Execution(format!(
                        "missing batch index shard {canonical:?}"
                    )));
                };
                let prefix = resolved;
                let view = metadata.index_views.get(&prefix).ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "missing batch index shard {prefix:?}"
                    ))
                })?;
                let header = IndexHeader::deserialize(&view.header).map_err(|e| {
                    DataFusionError::Execution(format!("batch header: {e}"))
                })?;
                if header.dim != config.params.dim
                    || (header.metric == lakesoul_vector::Metric::L2)
                        != (index_metric == "L2")
                {
                    return Err(DataFusionError::Execution(
                        "index header differs from vector declaration".into(),
                    ));
                }
                let (segments, coverage) = super::segments_with_coverage(view);
                validate_coverage(&files, &coverage)?;
                shards.push(NativeBatchShardDescriptor {
                    index_prefix: prefix,
                    commit_id: view.commit_id,
                    generation: view.generation,
                    version: view.version,
                    header: view.header.clone(),
                    segments,
                    files,
                    coverage,
                    mutation_head: view.mutation_head.clone(),
                    mutation_records: view.mutation_records,
                });
            }
            let pins: Vec<_> = shards
                .iter()
                .map(|s| (s.index_prefix.clone(), s.commit_id))
                .collect();
            let lease = match catalog
                .acquire_snapshot_read_views(&metadata, &pins, "native-vector-batch")
                .await
            {
                Ok(lease) => lease,
                Err(LakeSoulMetaDataError::CommitConflict(_)) if attempt < 2 => continue,
                Err(error) => return Err(metadata_error(error)),
            };
            let snapshot = Self::with_lease(
                NativeBatchSnapshotDescriptor {
                    table_id: metadata.table_info.table_id.clone(),
                    table_path: metadata.table_info.table_path.clone(),
                    column: column.into(),
                    epoch: crate::vector_index::vector_index_epoch(
                        &metadata.table_info.properties,
                    ),
                    dim: config.params.dim,
                    metric: index_metric.into(),
                    schema: provider.file_schema.as_ref().clone(),
                    partitions: metadata
                        .partitions
                        .iter()
                        .map(|p| (p.partition_desc.clone(), p.version))
                        .collect(),
                    read_lease_id: Some(lease.lease_id.to_string()),
                    shards,
                },
                store,
                lease,
            )?;
            if cacheable {
                remember_batch_snapshot(
                    &heads.table_id,
                    &cache_key,
                    Arc::clone(&snapshot),
                );
            }
            return Ok(snapshot);
        }
        unreachable!("bounded snapshot retry loop returns")
    }
    fn with_lease(
        descriptor: NativeBatchSnapshotDescriptor,
        store: Arc<dyn ObjectStore>,
        lease: IndexReadLeaseGuard,
    ) -> Result<Arc<Self>> {
        let layout = KeyLayout::from_schema(&descriptor.schema, &["id".into()])
            .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
        let key_kind = layout.kind_hash();
        let loaded = descriptor.shards.iter().map(|_| OnceCell::new()).collect();
        Ok(Arc::new(Self {
            descriptor,
            store,
            lease: Arc::new(lease),
            key_kind,
            loaded,
            metrics: NativeBatchMetrics::default(),
        }))
    }
    pub fn ensure_valid(&self) -> Result<()> {
        self.lease.ensure_valid().map_err(metadata_error)
    }
    pub async fn cancelled(&self) {
        self.lease.cancelled().await
    }
    pub fn dim(&self) -> usize {
        self.descriptor.dim
    }
    pub fn metric(&self) -> &str {
        &self.descriptor.metric
    }
    pub fn descriptor(&self) -> &NativeBatchSnapshotDescriptor {
        &self.descriptor
    }
    pub fn is_empty(&self) -> bool {
        self.descriptor.shards.is_empty()
    }
    pub async fn from_descriptor(
        descriptor: NativeBatchSnapshotDescriptor,
        store: Arc<dyn ObjectStore>,
        catalog: &VectorCatalog,
    ) -> Result<Arc<Self>> {
        let pins: Vec<_> = descriptor
            .shards
            .iter()
            .map(|s| (s.index_prefix.clone(), s.commit_id))
            .collect();
        let parent = descriptor.read_lease_id.as_deref().ok_or_else(|| {
            DataFusionError::Execution(
                "distributed batch snapshot has no parent read lease".into(),
            )
        })?;
        let parent = uuid::Uuid::parse_str(parent).map_err(|_| {
            DataFusionError::Execution(
                "invalid distributed batch read lease token".into(),
            )
        })?;
        let lease = catalog
            .acquire_protected_read_views(&pins, parent, "native-vector-worker")
            .await
            .map_err(metadata_error)?;
        Self::with_lease(descriptor, store, lease)
    }
    /// Conservative bound: inputs/outputs are reserved separately by SQL.
    pub fn estimated_work_bytes(
        &self,
        queries: usize,
        options: &NativeBatchOptions,
    ) -> Result<usize> {
        let overflow = || {
            DataFusionError::ResourcesExhausted("batch memory estimate overflow".into())
        };
        let per_query = self
            .dim()
            .checked_mul(40)
            .and_then(|n| {
                options
                    .candidates()
                    .ok()?
                    .checked_mul(self.descriptor.shards.len().max(1))?
                    .checked_mul(256)?
                    .checked_add(n)
            })
            .ok_or_else(overflow)?;
        queries
            .checked_mul(per_query)
            .and_then(|n| n.checked_add(1024 * 1024))
            .ok_or_else(overflow)
    }
    async fn shard(&self, index: usize, cancel: Arc<AtomicBool>) -> Result<LoadedShard> {
        let descriptor = self.descriptor.shards[index].clone();
        let store = Arc::clone(&self.store);
        let lease = Arc::clone(&self.lease);
        let key_kind = self.key_kind;
        // One strategy for the whole batch snapshot: eager only when the total
        // index fits the L1 budget. Result-neutral (same probes/rows).  A
        // 10M/16-bucket packed index is ~1.5 GB: eager here materialised every
        // shard (~33 s per search_batch call on MinIO) and bypassed the lazy
        // shard cache the single-query path fills.  Above 768 MiB prefer lazy
        // even when the budget nominally fits, and reuse the process-wide
        // cached shard (eager or lazy) before loading.
        let total_index_bytes: u64 = self
            .descriptor
            .shards
            .iter()
            .flat_map(|shard| shard.segments.iter())
            .map(|segment| segment.file_size)
            .sum();
        let prefer_lazy = if total_index_bytes > 768 * 1024 * 1024 {
            Some(true)
        } else {
            crate::vector_batch::prefer_lazy_for_total(total_index_bytes)
        };
        if let Some(cached) = lakesoul_io::vector::search::cached_typed_shard_for_store(
            &store,
            &descriptor.index_prefix,
            descriptor.commit_id,
            key_kind,
        )
        .await
        {
            return Ok(cached);
        }
        self.loaded[index]
            .get_or_try_init(|| async move {
                tokio::task::spawn_blocking(move || {
                    lakesoul_io::session::GLOBAL_RUNTIME.block_on(async move {
                        // Keep protection until the actual loader has stopped,
                        // even if its consumer drops the waiting future.
                        let _lease = lease;
                        tokio::select! {
                            result = load_typed_shard_with_strategy(
                                &store, &descriptor.index_prefix, descriptor.commit_id,
                                descriptor.version, &descriptor.header, &descriptor.segments,
                                descriptor.mutation_head.as_deref(), descriptor.mutation_records,
                                key_kind, prefer_lazy,
                            ) => result.map_err(|e| DataFusionError::External(e.into_boxed_error()))?
                                .ok_or_else(|| DataFusionError::Execution("pinned batch shard cannot load".into())),
                            _ = cancellation_requested(&cancel) => Err(DataFusionError::Execution("batch shard load cancelled".into())),
                            _ = _lease.cancelled() => {
                                cancel.store(true,Ordering::Release);
                                Err(DataFusionError::Execution("batch read lease lost during shard load".into()))
                            }
                        }
                    })
                }).await.map_err(|error| DataFusionError::Execution(format!("batch shard load task: {error}")))?
            }).await.cloned()
    }
    pub async fn search(
        &self,
        queries: &[Vec<f32>],
        options: &NativeBatchOptions,
        cancel: Arc<AtomicBool>,
    ) -> Result<Vec<Vec<NativeBatchHit>>> {
        options.validate()?;
        self.lease.ensure_valid().map_err(metadata_error)?;
        cancelled(&cancel)?;
        if queries.len() > MAX_BATCH_QUERIES
            || queries
                .iter()
                .any(|q| q.len() != self.dim() || q.iter().any(|v| !v.is_finite()))
        {
            return Err(DataFusionError::Plan(
                "invalid batch query dimensions/values/count".into(),
            ));
        }
        if queries.is_empty() {
            return Ok(Vec::new());
        }
        let work = self.estimated_work_bytes(queries.len(), options)?;
        if work > options.memory_bytes {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "batch window needs {work} bytes; budget {}: reduce query_window",
                options.memory_bytes
            )));
        }
        self.metrics.windows.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .queries
            .fetch_add(queries.len() as u64, Ordering::Relaxed);
        let mut per_query: Vec<Vec<(usize, VectorHit)>> = vec![Vec::new(); queries.len()];
        let trace_queries = std::env::var("LAKESOUL_VECTOR_QUERY_TRACE").is_ok();
        let (mut trace_clusters, mut trace_query_clusters, mut trace_blocks, mut trace_loads, mut trace_candidates) =
            (0usize, 0usize, 0usize, 0usize, 0usize);
        // Probe shards concurrently: a lazy 10M batch that touches ~half the
        // clusters used to serialize 16 shard loads, so the first batch call
        // paid the whole 1.5 GB decode sequentially (~25 s). Shards are
        // independent, so bounded concurrency only changes wall time; the
        // per-query merge below keeps the same ranking.
        let shard_concurrency = std::env::var("LAKESOUL_VECTOR_BATCH_SHARD_CONCURRENCY")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(8)
            .min(self.descriptor.shards.len().max(1));
        let shard_results: Vec<(
            usize,
            Vec<Vec<VectorHit>>,
            lakesoul_vector::rabitq::ivf::BatchSearchDiagnostics,
        )> = futures::stream::iter(0..self.descriptor.shards.len())
            .map(|i| {
              let cancel = Arc::clone(&cancel);
              async move {
                cancelled(&cancel)?;
                let shard = self.shard(i, Arc::clone(&cancel)).await?;
                let input = queries.to_vec();
                let opts = options.clone();
                let stop = Arc::clone(&cancel);
                let lease = Arc::clone(&self.lease);
                let mut task = tokio::task::spawn_blocking(move || {
                    let _lease = lease;
                    let refs: Vec<_> = input.iter().map(Vec::as_slice).collect();
                    shard
                        .search_batch_with_options(
                            &refs,
                            opts.candidates()?,
                            opts.nprobe,
                            &lakesoul_vector::rabitq::ivf::BatchSearchOptions {
                                query_tile_size: 16,
                                parallelism: opts.effective_parallelism(),
                                cancellation: Some(stop),
                            },
                        )
                        .map_err(|e| DataFusionError::External(e.into_boxed_error()))
                });
                let (hits, diagnostics) = tokio::select! {
                    result = &mut task => result.map_err(|e| DataFusionError::Execution(format!("batch probe task: {e}")))??,
                    _ = self.lease.cancelled() => {
                        cancel.store(true,Ordering::Release);
                        let _ = task.await;
                        return Err(DataFusionError::Execution("batch read lease lost".into()));
                    }
                };
                if hits.len() != queries.len() {
                    return Err(DataFusionError::Internal(
                        "batch kernel query count mismatch".into(),
                    ));
                }
                Ok::<_, DataFusionError>((i, hits, diagnostics))
              }
            })
            .buffer_unordered(shard_concurrency)
            .try_collect()
            .await?;
        for (i, hits, diagnostics) in shard_results {
            if trace_queries {
                trace_clusters += diagnostics.cluster_visits;
                trace_query_clusters += diagnostics.query_cluster_visits;
                trace_blocks += diagnostics.block_reads;
                trace_loads += diagnostics.lazy_cluster_loads;
                trace_candidates += diagnostics.candidates;
            }
            self.metrics
                .cluster_loads
                .fetch_add(diagnostics.lazy_cluster_loads as u64, Ordering::Relaxed);
            self.metrics
                .shared_block_reuses
                .fetch_add(diagnostics.shared_block_reuses as u64, Ordering::Relaxed);
            self.metrics
                .peak_workers
                .fetch_max(diagnostics.workers as u64, Ordering::Relaxed);
            self.metrics.shard_probes.fetch_add(1, Ordering::Relaxed);
            for (out, values) in per_query.iter_mut().zip(hits) {
                out.extend(values.into_iter().map(|hit| (i, hit)));
            }
        }
        self.lease.ensure_valid().map_err(metadata_error)?;
        cancelled(&cancel)?;
        if queries.len() > MAX_BATCH_QUERIES
            || queries
                .iter()
                .any(|q| q.len() != self.dim() || q.iter().any(|v| !v.is_finite()))
        {
            return Err(DataFusionError::Plan(
                "invalid batch query dimensions/values/count".into(),
            ));
        }
        if queries.is_empty() {
            return Ok(Vec::new());
        }
        let work = self.estimated_work_bytes(queries.len(), options)?;
        if work > options.memory_bytes {
            return Err(DataFusionError::ResourcesExhausted(format!(
                "batch window needs {work} bytes; budget {}: reduce query_window",
                options.memory_bytes
            )));
        }
        self.metrics.windows.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .queries
            .fetch_add(queries.len() as u64, Ordering::Relaxed);
        let mut per_query: Vec<Vec<(usize, VectorHit)>> = vec![Vec::new(); queries.len()];
        for i in 0..self.descriptor.shards.len() {
            cancelled(&cancel)?;
            let shard = self.shard(i, Arc::clone(&cancel)).await?;
            let input = queries.to_vec();
            let opts = options.clone();
            let stop = Arc::clone(&cancel);
            let lease = Arc::clone(&self.lease);
            let mut task = tokio::task::spawn_blocking(move || {
                let _lease = lease;
                let refs: Vec<_> = input.iter().map(Vec::as_slice).collect();
                shard
                    .search_batch_with_options(
                        &refs,
                        opts.candidates().unwrap(),
                        opts.nprobe,
                        &lakesoul_vector::rabitq::ivf::BatchSearchOptions {
                            query_tile_size: 16,
                            parallelism: opts.effective_parallelism(),
                            cancellation: Some(stop),
                        },
                    )
                    .map_err(|e| DataFusionError::External(e.into_boxed_error()))
            });
            let (hits, diagnostics) = tokio::select! {
                result = &mut task => result.map_err(|e| DataFusionError::Execution(format!("batch probe task: {e}")))??,
                _ = self.lease.cancelled() => {
                    cancel.store(true,Ordering::Release);
                    let _ = task.await;
                    return Err(DataFusionError::Execution("batch read lease lost".into()));
                }
            };
            self.metrics
                .cluster_loads
                .fetch_add(diagnostics.lazy_cluster_loads as u64, Ordering::Relaxed);
            self.metrics
                .shared_block_reuses
                .fetch_add(diagnostics.shared_block_reuses as u64, Ordering::Relaxed);
            self.metrics
                .peak_workers
                .fetch_max(diagnostics.workers as u64, Ordering::Relaxed);
            self.metrics.shard_probes.fetch_add(1, Ordering::Relaxed);
            if hits.len() != queries.len() {
                return Err(DataFusionError::Internal(
                    "batch kernel query count mismatch".into(),
                ));
            }
            for (out, values) in per_query.iter_mut().zip(hits) {
                out.extend(values.into_iter().map(|hit| (i, hit)));
            }
        }
        self.lease.ensure_valid().map_err(metadata_error)?;
        if trace_queries {
            eprintln!(
                "VECTOR_QUERY_TRACE clusters={trace_clusters} query_clusters={trace_query_clusters} block_reads={trace_blocks} lazy_loads={trace_loads} candidates={trace_candidates}"
            );
        }
        if options.exact {
            self.exact_rerank(queries, per_query, options, cancel).await
        } else {
            let layout = KeyLayout::from_schema(&self.descriptor.schema, &["id".into()])
                .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
            let codec = KeyCodec::new(layout)
                .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
            let rows = per_query
                .into_iter()
                .map(|hits| {
                    finalize_hits(&codec, hits, options.top_k, self.metric() == "L2")
                })
                .collect::<Result<Vec<_>>>()?;
            cancelled(&cancel)?;
            self.ensure_valid()?;
            Ok(rows)
        }
    }
    async fn exact_rerank(
        &self,
        queries: &[Vec<f32>],
        hits: Vec<Vec<(usize, VectorHit)>>,
        options: &NativeBatchOptions,
        cancel: Arc<AtomicBool>,
    ) -> Result<Vec<Vec<NativeBatchHit>>> {
        cancelled(&cancel)?;
        let schema = Arc::new(self.descriptor.schema.clone());
        let declared_field = schema.field_with_name(&self.descriptor.column)?;
        let field = match declared_field.data_type() {
            DataType::List(item) | DataType::LargeList(item) => Arc::new(
                declared_field
                    .clone()
                    .with_data_type(DataType::FixedSizeList(
                        item.clone(),
                        i32::try_from(self.dim()).map_err(|_| {
                            DataFusionError::Plan(
                                "index dimension exceeds Arrow list limit".into(),
                            )
                        })?,
                    )),
            ),
            _ => Arc::new(declared_field.clone()),
        };
        let store = Arc::clone(&self.store);
        let mut ranks: BTreeMap<(usize, String), u64> = BTreeMap::new();
        for (shard_index, shard) in self.descriptor.shards.iter().enumerate() {
            let coverage: HashMap<&str, u64> = shard
                .coverage
                .iter()
                .map(|(path, birth)| (path.as_str(), *birth))
                .collect();
            for file in &shard.files {
                let rank = if shard.coverage.is_empty() {
                    // Legacy descriptor without a shard-level list: fall back
                    // to the per-segment copies.
                    shard
                        .segments
                        .iter()
                        .filter(|s| {
                            s.data_files.iter().any(|f| {
                                object_identity(f) == object_identity(file)
                            })
                        })
                        .map(|s| s.birth_version)
                        .max()
                        .unwrap_or(0)
                } else {
                    coverage.get(file.as_str()).copied().unwrap_or(0)
                };
                ranks.insert((shard_index, file.clone()), rank);
            }
        }
        let mut files: Vec<_> = ranks.into_iter().collect();
        files.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        let ascending = self.metric() == "L2";
        let input = queries.to_vec();
        let stop = Arc::clone(&cancel);
        let lease = Arc::clone(&self.lease);
        let k = options.top_k;
        let parallelism = options.effective_parallelism();
        let io_concurrency = options.io_concurrency;
        let mut task = tokio::task::spawn_blocking(
            move || -> Result<(Vec<Vec<NativeBatchHit>>, u64)> {
                let _lease = lease;
                let layout = KeyLayout::from_schema(schema.as_ref(), &["id".into()])
                    .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
                let codec = KeyCodec::new(layout)
                    .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
                let mut candidates: Vec<_> =
                    hits.into_iter().map(deduplicate_hits).collect();
                let mut references: BTreeMap<(usize, IndexKey), Vec<(usize, usize)>> =
                    BTreeMap::new();
                for (q, hits) in candidates.iter().enumerate() {
                    for (candidate, (shard, hit)) in hits.iter().enumerate() {
                        references
                            .entry((*shard, hit.key.clone()))
                            .or_default()
                            .push((q, candidate));
                    }
                }
                let keys: Vec<_> = references.keys().cloned().collect();
                let mut owners: HashMap<(usize, IndexKey), u64> =
                    HashMap::with_capacity(keys.len());
                let mut blocks = 0u64;
                // Open and retain only a bounded group of sources. A many-file
                // table must not pin every file's key mapping for the whole window.
                for file_group in files.chunks(io_concurrency) {
                    cancelled(&stop)?;
                    let opened: Vec<_> = lakesoul_io::session::GLOBAL_RUNTIME.block_on(async {
                    let opens = futures::stream::iter(file_group.iter().cloned()).map(|((shard_index,file),rank)| {
                        let store = Arc::clone(&store);
                        let field = Arc::clone(&field);
                        async move {
                            let location = file_location(&file)?;
                            let format = PhysicalFormat::from_extension(location.as_ref())
                                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
                            let source = VectorBlockSource::open_cached(store,&location,format,
                                &["id".into()],&[DataType::Int64],&field).await.ok_or_else(||
                                    DataFusionError::NotImplemented(format!("cannot open exact batch source {file:?}")))?;
                            Ok::<_,DataFusionError>((shard_index,source,rank))
                        }
                    }).buffered(io_concurrency).try_collect::<Vec<_>>();
                    tokio::select! {
                        result = opens => result,
                        _ = cancellation_requested(&stop) => Err(DataFusionError::Execution("batch source open cancelled".into())),
                        _ = _lease.cancelled() => {
                            stop.store(true,Ordering::Release);
                            Err(DataFusionError::Execution("batch read lease lost opening sources".into()))
                        }
                    }
                })?;
                    let mut jobs = Vec::new();
                    for (shard_index, source, rank) in opened {
                        cancelled(&stop)?;
                        let mut requests = Vec::new();
                        let shard_keys: Vec<_> = keys
                            .iter()
                            .filter(|(shard, _)| *shard == shard_index)
                            .collect();
                        let prefixes: Vec<_> =
                            shard_keys.iter().map(|(_, key)| key.as_bytes()).collect();
                        for (key, matched) in
                            shard_keys.into_iter().zip(source.lookup_matches(&prefixes))
                        {
                            match matched {
                                PrefixMatch::Missing => {}
                                PrefixMatch::Multiple if !owners.contains_key(key) => {
                                    return Err(DataFusionError::Execution(
                                        "ambiguous visible key in exact batch".into(),
                                    ));
                                }
                                PrefixMatch::Multiple => {}
                                PrefixMatch::Unique(row) => {
                                    if let Some(old_rank) = owners.get(key) {
                                        if *old_rank == rank {
                                            return Err(DataFusionError::Execution("equal-rank files both own an exact batch key".into()));
                                        }
                                        continue; // A newer immutable file owns it.
                                    }
                                    owners.insert(key.clone(), rank);
                                    for &(query, candidate) in &references[key] {
                                        requests.push((query, candidate, row));
                                    }
                                }
                            }
                        }
                        if !requests.is_empty() {
                            jobs.push((source, requests));
                        }
                    }
                    let scored = lakesoul_vector::rabitq::ivf::batch::map_batch_jobs(
                        jobs,
                        parallelism,
                        |(source, requests)| -> Result<_> {
                            cancelled(&stop)?;
                            let (scores, count) = source
                                .score_batch_rows(&requests, &input, ascending, &stop)
                                .ok_or_else(|| {
                                    DataFusionError::Execution(
                                        "exact batch block scoring failed or cancelled"
                                            .into(),
                                    )
                                })?;
                            Ok((requests, scores, count))
                        },
                    );
                    for scored in scored {
                        let (requests, scores, count) = scored?;
                        blocks += count;
                        for ((q, c, _), score) in requests.iter().zip(scores) {
                            candidates[*q][*c].1.score =
                                if ascending { score } else { -score };
                        }
                    }
                }
                if owners.len() != keys.len() {
                    return Err(DataFusionError::Execution(
                        "ANN key missing from exact batch snapshot".into(),
                    ));
                }
                let rows = candidates
                    .into_iter()
                    .map(|hits| finalize_hits(&codec, hits, k, ascending))
                    .collect::<Result<Vec<_>>>()?;
                Ok((rows, blocks))
            },
        );
        let (rows, blocks) = tokio::select! {
            result=&mut task => result.map_err(|e| DataFusionError::Execution(format!("exact batch task: {e}")))??,
            _=self.lease.cancelled() => {
                cancel.store(true,Ordering::Release);
                let _=task.await;
                return Err(DataFusionError::Execution("batch read lease lost during rerank".into()));
            }
        };
        self.metrics
            .rerank_blocks
            .fetch_add(blocks, Ordering::Relaxed);
        cancelled(&cancel)?;
        self.ensure_valid()?;
        Ok(rows)
    }
}
fn file_location(file: &str) -> Result<Path> {
    if let Ok(url) = url::Url::parse(file) {
        Path::from_url_path(url.path())
            .map_err(|e| DataFusionError::Execution(e.to_string()))
    } else {
        Ok(Path::from(file))
    }
}
fn deduplicate_hits(hits: Vec<(usize, VectorHit)>) -> Vec<(usize, VectorHit)> {
    let mut newest: BTreeMap<(usize, IndexKey), VectorHit> = BTreeMap::new();
    for (shard, hit) in hits {
        newest
            .entry((shard, hit.key.clone()))
            .and_modify(|old| {
                if (hit.birth_version, hit.version) > (old.birth_version, old.version) {
                    *old = hit.clone();
                }
            })
            .or_insert(hit);
    }
    newest
        .into_iter()
        .map(|((shard, _), hit)| (shard, hit))
        .collect()
}
fn finalize_hits(
    codec: &KeyCodec,
    hits: Vec<(usize, VectorHit)>,
    k: usize,
    l2: bool,
) -> Result<Vec<NativeBatchHit>> {
    let hits = deduplicate_hits(hits);
    let keys: Vec<_> = hits.iter().map(|(_, h)| &h.key).collect();
    let ids = super::decode_ids_refs(codec, &keys)?;
    let mut rows: Vec<_> = hits
        .into_iter()
        .zip(ids)
        .filter_map(|((_, hit), id)| {
            if !hit.score.is_finite() {
                return None;
            }
            let distance = if l2 {
                (f64::from(hit.score).max(0.0)).sqrt()
            } else {
                -f64::from(hit.score)
            };
            distance
                .is_finite()
                .then_some(NativeBatchHit { id, distance })
        })
        .collect();
    rows.sort_by(|a, b| a.distance.total_cmp(&b.distance).then(a.id.cmp(&b.id)));
    rows.truncate(k);
    Ok(rows)
}

#[cfg(test)]
mod tests {
    /// The pre-coverage wire shape of one shard, kept only to prove that a new
    /// coordinator's payload stays readable by an older worker (unknown fields
    /// are ignored by serde by default). The field list mirrors the released
    /// descriptor before `coverage` was added.
    #[derive(Debug, serde::Deserialize)]
    #[allow(dead_code)]
    struct LegacyShardWire {
        index_prefix: String,
        commit_id: i64,
        generation: u64,
        version: u64,
        header: Vec<u8>,
        segments: Vec<SegmentEntry>,
        files: Vec<String>,
        mutation_head: Option<String>,
        mutation_records: u32,
    }

    #[derive(Debug, serde::Deserialize)]
    #[allow(dead_code)]
    struct LegacyDescriptorWire {
        table_id: String,
        table_path: String,
        column: String,
        epoch: i64,
        dim: usize,
        metric: String,
        schema: arrow::datatypes::Schema,
        partitions: Vec<(String, i32)>,
        shards: Vec<LegacyShardWire>,
        read_lease_id: Option<String>,
    }

    fn coverage_wire_descriptor() -> NativeBatchSnapshotDescriptor {
        let segment = SegmentEntry {
            cluster_id: 7,
            segment_version: 0,
            segment_filename: "_builds/lease/pack.seg#0:128".to_string(),
            num_vectors: 12,
            file_size: 128,
            data_files: Vec::new(),
            birth_version: 5,
        };
        NativeBatchSnapshotDescriptor {
            table_id: "table-1".to_string(),
            table_path: "file:///tmp/table".to_string(),
            column: "vec".to_string(),
            epoch: 3,
            dim: 2,
            metric: "L2".to_string(),
            schema: arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new(
                "id",
                arrow::datatypes::DataType::Int64,
                false,
            )]),
            partitions: vec![("-5".to_string(), 9)],
            shards: vec![NativeBatchShardDescriptor {
                index_prefix: "table/_vector_index/vec/-5/0".to_string(),
                commit_id: 41,
                generation: 2,
                version: 9,
                header: vec![1, 2, 3],
                segments: vec![segment],
                files: vec!["table/p/-5/part-0.vortex".to_string()],
                coverage: vec![("table/p/-5/part-0.vortex".to_string(), 5)],
                mutation_head: None,
                mutation_records: 0,
            }],
            read_lease_id: Some("lease-1".to_string()),
        }
    }

    #[test]
    fn batch_descriptor_wire_format_is_forward_and_backward_compatible() {
        let descriptor = coverage_wire_descriptor();
        let wire = serde_json::to_value(&descriptor).unwrap();
        // New coordinator payload: coverage is present and segments are bare,
        // so a new worker keeps the O(files) clone cost.
        assert!(wire["shards"][0].get("coverage").is_some());
        assert_eq!(
            wire["shards"][0]["segments"][0]["data_files"],
            serde_json::json!([])
        );

        // New coordinator -> old worker: the extra field is ignored and the
        // released shard shape still deserializes. Narrowing (empty)
        // data_files is harmless because native batch workers load shards from
        // segment references only; coverage/data_files are consumed by the
        // coordinator's prepare validation and exact re-rank fallback.
        let legacy: LegacyDescriptorWire = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(legacy.shards.len(), 1);

        // Old coordinator -> new worker: a missing coverage list defaults to
        // empty, and the legacy per-segment file lists survive for the exact
        // re-rank fallback. No wire-format change is required.
        let mut old = wire;
        old["shards"][0]
            .as_object_mut()
            .unwrap()
            .remove("coverage");
        old["shards"][0]["segments"][0]["data_files"] =
            serde_json::json!(["table/p/-5/part-0.vortex"]);
        let parsed: NativeBatchSnapshotDescriptor = serde_json::from_value(old).unwrap();
        assert!(parsed.shards[0].coverage.is_empty());
        assert_eq!(
            parsed.shards[0].segments[0].data_files,
            vec!["table/p/-5/part-0.vortex".to_string()]
        );
    }


    use super::*;

    #[test]
    fn snapshot_groups_use_metadata_identity_and_keep_file_order() {
        let file = |partition: &str, path: &str, bucket| DataFileInfo {
            partition_desc: partition.into(),
            path: path.into(),
            bucket_id: Some(bucket),
            ..Default::default()
        };
        let files = vec![
            file(
                "p=compactdir1,q=2",
                "s3://bucket/table/compactdir9/p=ignored/part-a_3.vortex",
                3,
            ),
            file(
                "p=other,q=2",
                "s3://bucket/table/compactdir1/part-b_3.vortex",
                3,
            ),
            file(
                "p=compactdir1,q=2",
                "s3://bucket/table/compactdir10/part-c_3.vortex",
                3,
            ),
        ];
        let groups = snapshot_shard_files("s3://bucket/table", &files, "vec").unwrap();
        assert_eq!(
            groups,
            vec![
                (
                    "table/_vector_index/vec/p=compactdir1/q=2/3".into(),
                    Some("table/p=compactdir1/q=2/_vector_index/vec/-5/3".into()),
                    vec![files[0].path.clone(), files[2].path.clone()]
                ),
                (
                    "table/_vector_index/vec/p=other/q=2/3".into(),
                    Some("table/p=other/q=2/_vector_index/vec/-5/3".into()),
                    vec![files[1].path.clone()]
                ),
            ]
        );
        assert!(
            snapshot_shard_files(
                "/tmp/table",
                &[DataFileInfo {
                    partition_desc: "-5".into(),
                    path: "/tmp/table/no_bucket.vortex".into(),
                    ..Default::default()
                }],
                "vec"
            )
            .is_err()
        );
    }
    #[test]
    fn work_parameters_cannot_overflow_or_disable_budget() {
        assert!(
            NativeBatchOptions {
                top_k: usize::MAX,
                exact: true,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(
            NativeBatchOptions {
                memory_bytes: 0,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
        assert!(NativeBatchOptions::default().validate().is_ok());
    }
    #[test]
    fn newest_version_wins_instead_of_stale_score() {
        let key = IndexKey::new([1, 2, 3]);
        let hits = deduplicate_hits(vec![
            (
                0,
                VectorHit {
                    key: key.clone(),
                    score: 0.1,
                    version: 1,
                    birth_version: 2,
                },
            ),
            (
                0,
                VectorHit {
                    key,
                    score: 1.5,
                    version: 0,
                    birth_version: 3,
                },
            ),
        ]);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].1.score, 1.5);
    }
}
