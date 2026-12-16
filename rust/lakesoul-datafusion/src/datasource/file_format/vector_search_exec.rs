// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 LakeSoul contributors

//! Physical execution plan that reads the vector-index candidates for a
//! table.
//!
//! The plan is produced by [`LakeSoulTableProvider::scan`] when the logical
//! plan carries the vector-search marker (see
//! [`VectorSearchPushdownRule`](crate::planner::vector_search_rule::VectorSearchPushdownRule)).
//! It reads each partition/bucket through the native [`LakeSoulReader`]
//! configured with the `vector_search_*` options, so the reader runs the
//! ANN search against that bucket's IVF+RaBitQ index and returns only the
//! candidate rows.  The `Sort` + `Limit` nodes above the scan then compute
//! the exact global top-k over the (small) candidate set.

use lakesoul_common::misc::SecretMap;
use std::fmt::Formatter;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};

use arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
    metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet},
    stream::RecordBatchStreamAdapter,
};
use object_store::path::Path as StorePath;
use rootcause::compat::boxed_error::IntoBoxedError;

use lakesoul_common::IndexKind;
use lakesoul_io::config::{
    LakeSoulIOConfig, LakeSoulIOConfigBuilder, OPTION_KEY_VECTOR_SEARCH_COLUMN,
    OPTION_KEY_VECTOR_SEARCH_METRIC, OPTION_KEY_VECTOR_SEARCH_NPROBE,
    OPTION_KEY_VECTOR_SEARCH_ORDER_BY, OPTION_KEY_VECTOR_SEARCH_PARALLELISM,
    OPTION_KEY_VECTOR_SEARCH_QUERY, OPTION_KEY_VECTOR_SEARCH_REQUESTS,
    OPTION_KEY_VECTOR_SEARCH_TOP_K,
};
use lakesoul_io::execution_trace::instrument_record_batch_stream;
use lakesoul_io::file_format::PhysicalFormat;
use lakesoul_io::index::IndexLease;
use lakesoul_io::index::commit::ResolvedIndex;
use lakesoul_io::index::key::{KeyCodec, KeyLayout};
use lakesoul_io::reader::{LakeSoulReader, SyncSendableMutableLakeSoulReader};
use lakesoul_io::session::LakeSoulIOSession;
use lakesoul_io::vector::search::{
    LoadedShard, OPTION_KEY_VECTOR_SHARD_IDENTITY, PreparedShardExclusions, VectorHit,
    VectorShardIdentity, VectorShardLoadEvent, cached_typed_shard_for_store,
    load_typed_shard_with_strategy,
};
use lakesoul_metadata::index_catalog::{
    IndexCommitView, IndexReadLeaseGuard, VectorCatalog, VectorSegmentEntry,
};
use lakesoul_metadata::index_source::{
    INDEX_SOURCE_PROTOCOL_VERSION, IndexSourceHeadToken, IndexSourceSnapshot,
    canonical_source_path, table_properties_use_cdc,
};
use lakesoul_vector::{IndexHeader, IndexKey, SegmentEntry};

use crate::udf::vector_search_marker::{LakeSoulVectorSearchConfig, VectorSearchRequest};

/// One resolved shard of a snapshot, ready to be probed.
struct CachedSnapshotShard {
    prefix: String,
    /// Data files of the scan group this shard was resolved for; the coverage
    /// proof is re-checked against them on every reuse.
    files: Vec<String>,
    /// Distinct file names the commit covers, so the per-query proof does not
    /// rebuild the same set from a thousand segment entries.
    covered: Vec<String>,
    view: Arc<IndexCommitView<VectorSegmentEntry>>,
    shard: LoadedShard,
    /// Immutable source evidence bound to `view`; absent for legacy snapshots.
    source_proof: Option<IndexSourceSnapshot>,
    pending_tail: Option<Arc<crate::vector_pending_tail::PendingTail>>,
    prepared_exclusions: Option<Arc<PreparedShardExclusions>>,
}

#[derive(Clone)]
enum ProbeExclusions {
    Prepared(Arc<PreparedShardExclusions>),
    Keyed(Arc<std::collections::HashSet<IndexKey>>),
}

/// Dynamic primary head fence for immutable evidence already validated on a
/// cache miss. Callers must also match the complete planned source cache key.
fn verified_source_bound_head_matches(
    vector_index_epoch: u64,
    expected_native_version: i32,
    view: &IndexCommitView<VectorSegmentEntry>,
    proof: &IndexSourceSnapshot,
    head: &IndexSourceHeadToken,
) -> bool {
    let Ok(epoch) = i64::try_from(vector_index_epoch) else {
        return false;
    };
    proof.protocol_version == INDEX_SOURCE_PROTOCOL_VERSION
        && proof.visibility_complete
        && (!table_properties_use_cdc(&proof.table_properties)
            || proof.cdc_visibility_complete)
        && head.visibility_complete
        && head.table_guard_current
        && head.protocol_version == Some(INDEX_SOURCE_PROTOCOL_VERSION)
        && head.commit_id == view.commit_id
        && i64::try_from(view.generation).ok() == Some(head.generation)
        && i64::try_from(view.version).ok() == Some(head.version)
        && proof.index_epoch == epoch
        && head.index_epoch == Some(epoch)
        && head.source_partition_version == Some(proof.source_partition_version)
        && head.current_partition_version == Some(expected_native_version)
        && head.codebook_id.as_deref() == Some(proof.codebook_id.as_str())
}

/// Full immutable evidence check on cold loads and in unit tests.
fn verified_source_base_matches(
    expected_prefix: &str,
    identity: Option<&VectorShardIdentity>,
    column: &str,
    vector_index_epoch: u64,
    view: &IndexCommitView<VectorSegmentEntry>,
    proof: Option<&IndexSourceSnapshot>,
    head: &IndexSourceHeadToken,
) -> bool {
    let (Some(identity), Some(proof)) = (identity, proof) else {
        return false;
    };
    let Ok(vector_index_epoch) = i64::try_from(vector_index_epoch) else {
        return false;
    };
    if proof.validate().is_err()
        || proof.protocol_version != INDEX_SOURCE_PROTOCOL_VERSION
        || !proof.visibility_complete
        || (table_properties_use_cdc(&proof.table_properties)
            && !proof.cdc_visibility_complete)
        || !head.visibility_complete
        || !head.table_guard_current
        || head.protocol_version != Some(INDEX_SOURCE_PROTOCOL_VERSION)
        || head.commit_id != view.commit_id
        || i64::try_from(view.generation).ok() != Some(head.generation)
        || i64::try_from(view.version).ok() != Some(head.version)
        || proof.index_epoch != vector_index_epoch
        || head.index_epoch != Some(vector_index_epoch)
        || head.source_partition_version != Some(proof.source_partition_version)
        || head.codebook_id.as_deref() != Some(proof.codebook_id.as_str())
        || proof.column != column
        || proof.partition_desc != identity.partition_desc
        || proof.bucket_id != identity.bucket_id
    {
        return false;
    }

    let Some(identity_table_path) =
        canonical_source_path(&identity.table_root)
            .ok()
            .map(|path| {
                let trimmed = path.trim_end_matches('/');
                if trimmed.is_empty() { "/" } else { trimmed }.to_string()
            })
    else {
        return false;
    };
    if identity_table_path != proof.table_path {
        return false;
    }
    let Ok(identity_prefix) = identity.prefix_for_column(column) else {
        return false;
    };
    let Ok(proof_prefix) = lakesoul_io::index::prefix::canonical_index_prefix(
        &proof.table_path,
        &proof.partition_desc,
        proof.bucket_id,
        IndexKind::Vector,
        column,
    ) else {
        return false;
    };
    identity_prefix == expected_prefix && proof_prefix == expected_prefix
}

pub(crate) fn verified_source_proof_matches(
    expected_prefix: &str,
    active_files: &[String],
    identity: Option<&VectorShardIdentity>,
    column: &str,
    vector_index_epoch: u64,
    view: &IndexCommitView<VectorSegmentEntry>,
    proof: Option<&IndexSourceSnapshot>,
    head: &IndexSourceHeadToken,
) -> bool {
    let Some(proof) = proof else {
        return false;
    };
    if !verified_source_base_matches(
        expected_prefix,
        identity,
        column,
        vector_index_epoch,
        view,
        Some(proof),
        head,
    ) || head.current_partition_version != Some(proof.source_partition_version)
    {
        return false;
    }
    let mut canonical_active_files = Vec::with_capacity(active_files.len());
    for file in active_files {
        let Ok(path) = canonical_source_path(file) else {
            return false;
        };
        canonical_active_files.push(path);
    }
    proof.source_files.len() == canonical_active_files.len()
        && proof
            .source_files
            .iter()
            .zip(canonical_active_files)
            .enumerate()
            .all(|(order, (source_file, active_path))| {
                source_file.path == active_path
                    && source_file.logical_file_order == order as u64
            })
}

/// Distinct data-file names covered by a shard commit.
fn covered_file_names(view: &IndexCommitView<VectorSegmentEntry>) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    let mut covered = Vec::new();
    // Source-proof commits record coverage once at the commit level and clear
    // the per-segment copies (a rebuild would otherwise duplicate every path
    // per cluster).  Prefer the commit list; legacy commits only carry the
    // per-segment lists.
    let commit_level = view.covered_files.as_deref().unwrap_or(&[]);
    let file_paths: Vec<&str> = if commit_level.is_empty() {
        view.segments
            .iter()
            .flat_map(|segment| segment.data_files.iter().map(String::as_str))
            .collect()
    } else {
        commit_level.iter().map(|file| file.path.as_str()).collect()
    };
    for file in file_paths {
        let name = file.rsplit('/').next().unwrap_or(file).to_string();
        if seen.insert(name.clone()) {
            covered.push(name);
        }
    }
    covered
}

/// Index shards of the exact file set a vector scan was planned from.
///
/// Data files are immutable, so a file set always describes the same rows: a
/// query planned against the set a previous query already resolved can reuse
/// its resolved commits and loaded shards.  Correctness does not rest on that
/// argument alone — the per-query coverage proof re-runs against the cached
/// commits and falls back to the reader path when it fails — and a data commit
/// changes the file set, which misses the cache and resolves afresh.
struct CachedSnapshot {
    key: String,
    /// Keeps the allocation identity in the cache key from being reused.
    _store: Arc<dyn object_store::ObjectStore>,
    shards: Vec<CachedSnapshotShard>,
    /// Exact commit protection for every snapshot, including legacy cached
    /// lazy shards. The historical field name also serves the verified path.
    verified_read_guard:
        Option<Arc<lakesoul_metadata::index_catalog::IndexReadLeaseGuard>>,
    bytes: usize,
}

/// How many snapshots stay pinned, and the memory they may hold.
///
/// The entries only add `Arc` references to shards the process-wide index cache
/// already owns, so the budget is a guard for the case where that cache evicts.
const SNAPSHOT_CACHE_ENTRIES: usize = 2;

fn snapshot_cache_bytes() -> usize {
    lakesoul_vector::cache_config::config().snapshot_bytes()
}

static SNAPSHOT_CACHE: LazyLock<Mutex<Vec<Arc<CachedSnapshot>>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

/// Whether the snapshot shard cache is enabled (`LAKESOUL_VECTOR_SNAPSHOT_CACHE=0`
/// turns it off for A/B runs).
/// Number of exact re-ranks served by the direct payload read.
///
/// Tests assert that a bucket holding several append-only files still takes
/// this path (and that an ambiguous key makes the query fall back instead of
/// returning wrong rows).
#[cfg(test)]
pub(crate) static EXACT_DIRECT_RUNS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Number of filtered queries served by the candidate probe (test only):
/// tests assert that a `WHERE` between the scan and the sort takes this path
/// instead of the reader's candidate scan.
#[cfg(test)]
pub(crate) static FILTERED_CANDIDATE_RUNS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

fn snapshot_cache_enabled() -> bool {
    !std::env::var("LAKESOUL_VECTOR_SNAPSHOT_CACHE").is_ok_and(|value| value == "0")
}

fn prepared_exclusions_enabled() -> bool {
    !std::env::var("LAKESOUL_VECTOR_PREPARED_EXCLUSIONS").is_ok_and(|value| value == "0")
}

fn snapshot_cache_get(key: &str) -> Option<Arc<CachedSnapshot>> {
    let cache = SNAPSHOT_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    cache.iter().find(|entry| entry.key == key).map(Arc::clone)
}

/// Drop every cached snapshot that references one index prefix.
///
/// `drop_vector_index` calls this after removing the shard; without it a
/// repeat query on the same file set could keep serving the deleted shard.
pub(crate) fn invalidate_snapshot_prefix(prefix: &str) {
    let target = prefix.trim_end_matches('/');
    let mut cache = SNAPSHOT_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    cache.retain(|entry| {
        !entry
            .shards
            .iter()
            .any(|slot| slot.prefix.trim_end_matches('/') == target)
    });
}

fn snapshot_cache_put(entry: Arc<CachedSnapshot>) {
    // Lazy shard handles are tiny and also live in the process-wide lazy-shard
    // cache; an eager fallback shard owns the whole decoded index, so the
    // snapshot cache must not pin it past the eager index cache's budget.
    if entry.shards.iter().any(|slot| slot.shard.is_eager()) {
        return;
    }
    if entry.bytes > snapshot_cache_bytes() {
        return;
    }
    let mut cache = SNAPSHOT_CACHE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    cache.retain(|existing| existing.key != entry.key);
    cache.insert(0, entry);
    cache.truncate(SNAPSHOT_CACHE_ENTRIES);
    // The entries pin shards the index cache may otherwise evict, so keep the
    // total footprint inside the budget as well.
    let mut total = cache.iter().map(|entry| entry.bytes).sum::<usize>();
    while cache.len() > 1 && total > snapshot_cache_bytes() {
        if let Some(dropped) = cache.pop() {
            total -= dropped.bytes;
        }
    }
}

/// Execution plan for the vector-index candidate scan.
#[derive(Debug)]
pub struct LakeSoulVectorSearchExec {
    /// Output schema: file columns followed by partition columns.
    schema: SchemaRef,
    /// Read schema of the candidate path: the projected file columns plus the
    /// partition columns (so a predicate or projection may reference either).
    candidate_schema: SchemaRef,
    /// File columns (partition columns excluded).
    file_schema: SchemaRef,
    /// (name, type) of the range partition columns.
    partition_cols: Vec<(String, DataType)>,
    /// One group of files (one partition/bucket) per partition of the scan.
    file_groups: Vec<Vec<PartitionedFile>>,
    /// Metadata identities in the same order as `file_groups`, when supplied.
    shard_identities: Option<Vec<VectorShardIdentity>>,
    /// Values of the partition columns for each file group (aligned with
    /// `partition_cols`).
    partition_values: Vec<Vec<ScalarValue>>,
    /// Object store URL used to reconstruct reader file URIs.
    object_store_url: ObjectStoreUrl,
    /// Primary key columns (the vector index returns primary key ids).
    primary_keys: Vec<String>,
    /// Object store configuration options (e.g. S3 credentials).
    object_store_options: SecretMap,
    /// CDC change column; when set, delete tombstones are dropped after the
    /// merge-on-read merge.
    cdc_column: String,
    /// Vector search parameters.
    vector_search: VectorSearchRequest,
    /// Physical form of the `Filter` predicate the plan has between this scan
    /// and the sort, when the pushdown rule matched one.  The filtered fast
    /// path evaluates it on its candidates to widen the probe until it found
    /// enough matching rows; the plan's own filter above then passes them
    /// through.
    filter: Option<Arc<dyn PhysicalExpr>>,
    /// `cdc_column != 'delete'`, when the table is CDC-enabled: the candidate
    /// path reads the rows again (merge-on-read drops the tombstones) and also
    /// evaluates this predicate so a deleted key can never be ranked.
    cdc_filter: Option<Arc<dyn PhysicalExpr>>,
    /// `LIMIT` of the plan above, when it has one: the scan may then keep only
    /// the rows that limit can return and defer the payload columns of the
    /// rest (`vector_search.deferred_payload`).
    fetch_limit: Option<usize>,
    /// Catalog used to resolve index commits and hold reader leases.
    catalog: VectorCatalog,
    #[cfg(test)]
    reject_index_metadata: bool,
    /// Table `vector_index_epoch`; part of the snapshot cache key so a plan
    /// from before a drop cannot reuse the dropped index.
    vector_index_epoch: u64,
    /// Require a current source publication proof for the PK/index-order path.
    verified_source_mode: bool,
    verified_fallback_schema: Option<SchemaRef>,
    query_source: Option<Arc<crate::vector_query_source::VectorQuerySource>>,
    source_client: Option<crate::vector_query_source::VectorSourceClient>,
    /// Opt in to one bounded statement for exact source proofs of cold views.
    batch_source_proofs_enabled: bool,
    /// Explicit vector-only attribution. It never changes a gate or a read.
    diagnostics_enabled: bool,
    diagnostic_counters: OnceLock<Box<[OnceLock<Count>; VectorDiagnostic::COUNT]>>,
    /// Runtime metrics.
    metrics: ExecutionPlanMetricsSet,
    /// Plan properties.
    properties: Arc<PlanProperties>,
}

// Rejections describe attempts, including retries, not successful MOR reads.
// Keep names static and never label a metric with a table, prefix, or error.
#[derive(Clone, Copy)]
#[repr(usize)]
#[allow(dead_code)] // diagnostic names are kept for trace stability even if a path is inactive
enum VectorDiagnostic {
    Snapshot,
    Heads,
    Pin,
    PayloadLoad,
    TailRead,
    Probe,
    SnapshotHit,
    SnapshotMiss,
    PayloadHit,
    PayloadMiss,
    PinConflict,
    HeadReadFailed,
    IndexHeadMissing,
    SourceProofMissing,
    SourceProofMismatch,
    CurrentPlanMoved,
    NativeCaptureUnavailable,
    NativeRecheckUnavailable,
    TailAdmissionRejected,
    TailWorkFailed,
    TailReadTimeout,
    PinUnusable,
    PayloadUnsupported,
    ViewResolve,
    ProofLookup,
    NativeCapture,
    NativeRecheck,
    MutationLoad,
    EagerSegmentLoadAndAssembly,
    EagerShardLoaderStarted,
    LazyShardLoaderStarted,
}

impl VectorDiagnostic {
    const COUNT: usize = Self::LazyShardLoaderStarted as usize + 1;

    fn name(self) -> &'static str {
        use VectorDiagnostic::*;
        match self {
            Snapshot => "vector_diag_snapshot_ns",
            Heads => "vector_diag_heads_ns",
            Pin => "vector_diag_pin_ns",
            PayloadLoad => "vector_diag_payload_load_ns",
            TailRead => "vector_diag_tail_read_ns",
            Probe => "vector_diag_probe_ns",
            SnapshotHit => "vector_diag_snapshot_cache_hit",
            SnapshotMiss => "vector_diag_snapshot_cache_miss",
            PayloadHit => "vector_diag_payload_cache_hit",
            PayloadMiss => "vector_diag_payload_cache_miss",
            PinConflict => "vector_diag_pin_conflict",
            HeadReadFailed => "vector_diag_reject_head_read_failed",
            IndexHeadMissing => "vector_diag_reject_index_head_missing",
            SourceProofMissing => "vector_diag_reject_source_proof_missing",
            SourceProofMismatch => "vector_diag_reject_source_proof_mismatch",
            CurrentPlanMoved => "vector_diag_reject_current_plan_moved",
            NativeCaptureUnavailable => "vector_diag_reject_native_capture_unavailable",
            NativeRecheckUnavailable => "vector_diag_reject_native_recheck_unavailable",
            TailAdmissionRejected => "vector_diag_reject_tail_admission",
            TailWorkFailed => "vector_diag_reject_tail_work_failed",
            TailReadTimeout => "vector_diag_reject_tail_read_timeout",
            PinUnusable => "vector_diag_reject_pin_unusable",
            PayloadUnsupported => "vector_diag_reject_payload_unsupported",
            ViewResolve => "vector_diag_view_resolve_ns",
            ProofLookup => "vector_diag_proof_lookup_ns",
            NativeCapture => "vector_diag_native_capture_ns",
            NativeRecheck => "vector_diag_native_recheck_ns",
            MutationLoad => "vector_diag_mutation_load_ns",
            EagerSegmentLoadAndAssembly => {
                "vector_diag_eager_segment_load_and_assembly_ns"
            }
            EagerShardLoaderStarted => "vector_diag_eager_shard_loader_started",
            LazyShardLoaderStarted => "vector_diag_lazy_shard_loader_started",
        }
    }
}

/// A cumulative diagnostic timer. Nested stages overlap and must not be summed
/// into an alternative SQL duration. Disabled plans do not read the clock or
/// register a metric.
struct VectorDiagnosticTimer {
    started: Option<std::time::Instant>,
    counter: Option<datafusion::physical_plan::metrics::Count>,
}

impl Drop for VectorDiagnosticTimer {
    fn drop(&mut self) {
        if let (Some(started), Some(counter)) = (&self.started, &self.counter) {
            counter
                .add(usize::try_from(started.elapsed().as_nanos()).unwrap_or(usize::MAX));
        }
    }
}

/// Path arithmetic of one bucket group, computed once per query.
struct GroupFiles {
    file_uris: Vec<String>,
    table_prefix: String,
    /// `(index_prefix, hash_bucket)` of every searched index column.
    index_prefixes: Vec<(String, u32)>,
    shard_identity: Option<VectorShardIdentity>,
}

impl GroupFiles {
    fn try_new(
        files: &[PartitionedFile],
        object_store_url: &ObjectStoreUrl,
        vector_search: &VectorSearchRequest,
        shard_identity: Option<&VectorShardIdentity>,
    ) -> DFResult<Self> {
        let file_uris = files
            .iter()
            .map(|f| file_uri(object_store_url, &f.object_meta.location))
            .collect::<Vec<_>>();
        let first = file_uris.first().ok_or_else(|| {
            DataFusionError::Internal("empty vector-search file group".into())
        })?;
        let table_prefix = shard_identity
            .map(|identity| identity.table_root.clone())
            .unwrap_or_else(|| derive_prefix(first));
        // Every searched column contributes its shard prefixes; a prefix is
        // resolved (and leased) once even when it appears twice.
        let mut index_prefixes = Vec::new();
        for column in &vector_search.columns {
            if let Some(identity) = shard_identity {
                let prefix =
                    identity
                        .prefix_for_column(&column.column)
                        .map_err(|error| {
                            DataFusionError::External(error.into_boxed_error())
                        })?;
                index_prefixes.push((prefix.clone(), identity.bucket_id));
                // Builders that derive the shard prefix from its data files
                // place a partitioned table's index inside the partition
                // directory; register that layout too so catalog resolution
                // finds either generation. Only one of the two normally
                // exists and the reader skips unresolved prefixes.
                if let Ok(legacy) = identity.legacy_prefix_for_column(&column.column)
                    && legacy != prefix
                {
                    index_prefixes.push((legacy, identity.bucket_id));
                }
            } else {
                index_prefixes.extend(lakesoul_io::index::prefix::derive_index_prefixes(
                    &file_uris,
                    &table_prefix,
                    IndexKind::Vector,
                    &column.column,
                ));
            }
        }
        Ok(Self {
            file_uris,
            table_prefix,
            index_prefixes,
            shard_identity: shard_identity.cloned(),
        })
    }
}

/// Current commits of one scan's shards, resolved with one catalog call.
type PinnedReaderViews<'a> = (
    &'a ResolvedShards,
    &'a std::collections::HashMap<String, Vec<Arc<IndexLease>>>,
);

#[derive(Clone)]
struct ResolvedShards {
    views: std::collections::HashMap<
        String,
        Option<Arc<IndexCommitView<VectorSegmentEntry>>>,
    >,
}

impl ResolvedShards {
    fn view(&self, index_prefix: &str) -> Option<&IndexCommitView<VectorSegmentEntry>> {
        self.views
            .get(index_prefix)
            .and_then(Option::as_ref)
            .map(Arc::as_ref)
    }
}

fn checked_vector_lease(guard: Arc<IndexReadLeaseGuard>) -> Arc<IndexLease> {
    let validate = Arc::clone(&guard);
    let cancellation = Arc::clone(&guard);
    Arc::new(IndexLease::new_checked(
        guard,
        move || {
            validate
                .ensure_valid()
                .map_err(|error| rootcause::report!(error).into())
        },
        move || {
            let guard = Arc::clone(&cancellation);
            async move { guard.cancelled().await }
        },
    ))
}

fn index_pin_conflict(error: &DataFusionError) -> bool {
    matches!(error, DataFusionError::External(error)
        if matches!(error.downcast_ref::<lakesoul_metadata::LakeSoulMetaDataError>(),
            Some(lakesoul_metadata::LakeSoulMetaDataError::CommitConflict(_))))
}

async fn fresh_vector_views(
    catalog: &VectorCatalog,
    prefixes: &[String],
    force_fresh: bool,
) -> DFResult<ResolvedShards> {
    if !force_fresh {
        return catalog
            .resolve_cached_many(prefixes)
            .await
            .map(|views| ResolvedShards { views })
            .map_err(|error| DataFusionError::External(Box::new(error)));
    }
    // Rebuild the ENTIRE set on primary without metadata/snapshot caches.
    // The atomic pin below rejects concurrent movement during that refresh.
    let mut views = std::collections::HashMap::new();
    for prefix in prefixes {
        let view = catalog
            .resolve_vector_primary(prefix)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        views.insert(prefix.clone(), view.map(Arc::new));
    }
    Ok(ResolvedShards { views })
}

async fn resolve_pinned_vector_views(
    catalog: &VectorCatalog,
    prefixes: &[String],
) -> DFResult<(ResolvedShards, Arc<IndexReadLeaseGuard>)> {
    for attempt in 0..2 {
        let views = fresh_vector_views(catalog, prefixes, attempt != 0).await?;
        let pins = views
            .views
            .iter()
            .filter_map(|(prefix, view)| {
                view.as_ref().map(|view| (prefix.clone(), view.commit_id))
            })
            .collect::<Vec<_>>();
        match catalog
            .acquire_pinned_read_views(&pins, &lease_owner())
            .await
        {
            Ok(guard) => return Ok((views, Arc::new(guard))),
            Err(lakesoul_metadata::LakeSoulMetaDataError::CommitConflict(_))
                if attempt == 0 => {}
            Err(error) => return Err(DataFusionError::External(Box::new(error))),
        }
    }
    unreachable!("bounded vector pin loop returns on its final attempt")
}

async fn checked_vector_future<T>(
    guard: &Arc<IndexReadLeaseGuard>,
    future: impl std::future::Future<Output = DFResult<T>>,
) -> DFResult<T> {
    guard
        .ensure_valid()
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    let result = tokio::select! {
        result = future => result,
        _ = guard.cancelled() => return Err(DataFusionError::Execution("vector index read lease was lost".into())),
    };
    guard
        .ensure_valid()
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    result
}

impl LakeSoulVectorSearchExec {
    /// Create a new vector-search scan plan.
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        schema: SchemaRef,
        candidate_schema: SchemaRef,
        file_schema: SchemaRef,
        partition_cols: Vec<(String, DataType)>,
        file_groups: Vec<Vec<PartitionedFile>>,
        partition_values: Vec<Vec<ScalarValue>>,
        object_store_url: ObjectStoreUrl,
        primary_keys: Vec<String>,
        object_store_options: SecretMap,
        cdc_column: String,
        vector_search: VectorSearchRequest,
        filter: Option<Arc<dyn PhysicalExpr>>,
        cdc_filter: Option<Arc<dyn PhysicalExpr>>,
        fetch_limit: Option<usize>,
        catalog: VectorCatalog,
        vector_index_epoch: u64,
    ) -> DFResult<Self> {
        Ok(Self {
            schema: Arc::clone(&schema),
            candidate_schema,
            file_schema,
            partition_cols,
            file_groups,
            shard_identities: None,
            partition_values,
            object_store_url,
            primary_keys,
            object_store_options,
            cdc_column,
            vector_search,
            filter,
            cdc_filter,
            fetch_limit,
            catalog,
            #[cfg(test)]
            reject_index_metadata: false,
            vector_index_epoch,
            verified_source_mode: false,
            verified_fallback_schema: None,
            query_source: None,
            source_client: None,
            batch_source_proofs_enabled: std::env::var(
                "LAKESOUL_VECTOR_BATCH_SOURCE_PROOFS",
            )
            .is_ok_and(|value| value == "1"),
            diagnostics_enabled: std::env::var("LAKESOUL_VECTOR_DIAGNOSTICS")
                .is_ok_and(|value| value == "1"),
            diagnostic_counters: OnceLock::new(),
            metrics: ExecutionPlanMetricsSet::new(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        })
    }

    fn diagnostic_counter(&self, diagnostic: VectorDiagnostic) -> Option<&Count> {
        if !self.diagnostics_enabled {
            return None;
        }
        let counters = self
            .diagnostic_counters
            .get_or_init(|| Box::new(std::array::from_fn(|_| OnceLock::new())));
        Some(counters[diagnostic as usize].get_or_init(|| {
            MetricBuilder::new(&self.metrics).counter(diagnostic.name(), 0)
        }))
    }

    fn record_diagnostic(&self, diagnostic: VectorDiagnostic) {
        if let Some(counter) = self.diagnostic_counter(diagnostic) {
            counter.add(1);
        }
    }

    #[allow(dead_code)]
    fn record_shard_load_diagnostic(&self, event: VectorShardLoadEvent) {
        let (diagnostic, elapsed) = match event {
            VectorShardLoadEvent::EagerLoaderStarted => {
                (VectorDiagnostic::EagerShardLoaderStarted, None)
            }
            VectorShardLoadEvent::LazyLoaderStarted => {
                (VectorDiagnostic::LazyShardLoaderStarted, None)
            }
            VectorShardLoadEvent::MutationLoad(elapsed) => {
                (VectorDiagnostic::MutationLoad, Some(elapsed))
            }
            VectorShardLoadEvent::EagerSegmentLoadAndAssembly(elapsed) => {
                (VectorDiagnostic::EagerSegmentLoadAndAssembly, Some(elapsed))
            }
        };
        if let Some(counter) = self.diagnostic_counter(diagnostic) {
            counter.add(elapsed.map_or(1, |elapsed| {
                usize::try_from(elapsed.as_nanos()).unwrap_or(usize::MAX)
            }));
        }
    }

    fn diagnostic_timer(&self, diagnostic: VectorDiagnostic) -> VectorDiagnosticTimer {
        let counter = self.diagnostic_counter(diagnostic).cloned();
        VectorDiagnosticTimer {
            started: counter.as_ref().map(|_| std::time::Instant::now()),
            counter,
        }
    }

    /// Opt in to validating an immutable source proof before serving PK-only
    /// index-order results. The default remains the legacy conservative gate.
    pub fn with_verified_source_mode(mut self, enabled: bool) -> Self {
        self.verified_source_mode = enabled;
        self
    }

    /// Bind vector acceleration to the table lifetime and ordered data UUIDs
    /// selected by this plan, rather than trusting a reusable version number.
    pub fn with_query_source(
        mut self,
        source: crate::vector_query_source::VectorQuerySource,
    ) -> Self {
        self.query_source = Some(Arc::new(source));
        self
    }

    pub fn with_source_client(
        mut self,
        client: lakesoul_metadata::MetaDataClientRef,
    ) -> Self {
        self.source_client = Some(crate::vector_query_source::VectorSourceClient(client));
        self
    }

    /// Validate the source proof for a query that still needs data rows
    /// (payload projection or exact re-rank), so the reader path can search
    /// the verified index and defer payload reads instead of falling back to a
    /// full MOR scan. Returns `None` when the proof is missing, stale, or the
    /// source is not fully covered; the caller then keeps the exact full-scan
    /// fallback.
    async fn verified_candidate_snapshot(
        &self,
        context: &Arc<TaskContext>,
    ) -> DFResult<Option<Arc<CachedSnapshot>>> {
        if !self.verified_source_mode || self.vector_search.columns.len() != 1 {
            return Ok(None);
        }
        let store = context
            .runtime_env()
            .object_store(self.object_store_url.clone())
            .map_err(|error| {
                DataFusionError::External(
                    rootcause::report!("failed to get object store: {}", error)
                        .into_boxed_error(),
                )
            })?;
        let groups = self
            .file_groups
            .iter()
            .enumerate()
            .map(|(index, group)| self.group_files(index, group))
            .collect::<DFResult<Vec<_>>>()?;
        let layout =
            KeyLayout::from_schema(self.file_schema.as_ref(), &self.primary_keys)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let expected_key_kind = layout.kind_hash();
        let cdc_free = self.cdc_column.is_empty();
        match self
            .expected_snapshot(
                &store,
                &groups,
                expected_key_kind,
                cdc_free,
                None,
                false,
                true,
            )
            .await
        {
            Ok(Some((snapshot, _, _))) => return Ok(Some(snapshot)),
            Ok(None) => {}
            Err(error) => {
                tracing::debug!(
                    %error,
                    "verified candidate proof validation failed; trying coverage fallback"
                );
            }
        }
        // Explicit Python/legacy one-shot builders may still publish a
        // coverage-only commit without a source proof. The candidate reader
        // path re-reads rows and enforces CDC tombstones and mutation masks, so
        // coverage is sufficient to keep exact/payload searches accelerated.
        // Index-only ordering remains proof-gated.
        self.record_diagnostic(VectorDiagnostic::SourceProofMismatch);
        Ok(self
            .expected_snapshot(
                &store,
                &groups,
                expected_key_kind,
                false,
                None,
                false,
                false,
            )
            .await?
            .map(|(snapshot, _, _)| snapshot))
    }

    fn pending_tail_eligible(&self) -> bool {
        self.verified_source_index_only_eligible()
            // Pending tail currently merges only visible suffix rows. CDC
            // tombstones in uncovered files must not be ignored by an
            // index-only path, so CDC tables use the exact/reader fallback
            // until CDC-aware tail exclusions are implemented.
            && self.cdc_column.is_empty()
            && self.vector_search.narrow
            && self.source_client.is_some()
            && self.query_source.is_some()
            && !std::env::var("LAKESOUL_VECTOR_PENDING_TAIL")
                .is_ok_and(|value| value == "0")
    }

    /// Carry the complete source schema for an unproven balanced snapshot.
    /// Keep projected-column order so existing physical predicates stay valid.
    pub fn with_verified_fallback_schema(mut self, full_schema: SchemaRef) -> Self {
        let mut fields: Vec<_> = self.candidate_schema.fields().iter().cloned().collect();
        for field in full_schema.fields() {
            if !fields.iter().any(|present| present.name() == field.name()) {
                fields.push(Arc::clone(field));
            }
        }
        self.verified_fallback_schema = Some(Arc::new(Schema::new(fields)));
        self
    }

    /// Attach metadata identities in exactly the same order as the file groups.
    /// The legacy constructor keeps deriving prefixes from files until supplied.
    pub fn with_shard_identities(
        mut self,
        identities: Vec<VectorShardIdentity>,
    ) -> DFResult<Self> {
        if identities.len() != self.file_groups.len() {
            return Err(DataFusionError::Internal(
                "vector shard identities must align with file groups".into(),
            ));
        }
        self.shard_identities = Some(identities);
        Ok(self)
    }

    /// File URIs and column-specific index prefixes of one logical shard.
    fn group_files(
        &self,
        index: usize,
        files: &[PartitionedFile],
    ) -> DFResult<GroupFiles> {
        GroupFiles::try_new(
            files,
            &self.object_store_url,
            &self.vector_search,
            self.shard_identities
                .as_ref()
                .and_then(|identities| identities.get(index)),
        )
    }

    /// Build the native reader configuration for one file group.
    ///
    /// Search readers receive exact resolved/pinned commits, including cache
    /// hits. Non-search readers use only the selected native files and filters;
    /// they must not acquire or attach a newer index snapshot.
    fn reader_config(
        &self,
        views: &ResolvedShards,
        leases_by_prefix: &std::collections::HashMap<String, Vec<Arc<IndexLease>>>,
        files: &GroupFiles,
        partition_values: &[ScalarValue],
        nprobe: usize,
        parallelism: usize,
        read_schema: &SchemaRef,
        filters: Vec<Expr>,
        search: bool,
    ) -> DFResult<LakeSoulIOConfig> {
        let GroupFiles {
            file_uris,
            table_prefix,
            index_prefixes,
            shard_identity,
        } = files;
        let file_uris = file_uris.clone();
        if file_uris.is_empty() {
            return Err(DataFusionError::Internal(
                "empty vector-search file group".into(),
            ));
        }
        let table_prefix = table_prefix.clone();
        let mut seen_prefixes: std::collections::HashSet<&str> =
            std::collections::HashSet::new();
        // A pure payload read (`search = false`) skips the shard wiring below:
        // the caller pinned the rows with primary-key filters, so the reader
        // must not restrict them to its own vector-search candidates again.
        let mut resolved_shards = Vec::with_capacity(index_prefixes.len());
        let mut leases = Vec::with_capacity(index_prefixes.len());
        if search {
            for (index_prefix, _bucket) in index_prefixes {
                if !seen_prefixes.insert(index_prefix.as_str()) {
                    continue;
                }
                let Some(view) = views.view(index_prefix.as_str()) else {
                    continue;
                };
                if let Some(prefix_leases) = leases_by_prefix.get(index_prefix.as_str()) {
                    leases.extend(prefix_leases.iter().cloned());
                }
                let mut segments: Vec<SegmentEntry> = view
                    .segments
                    .iter()
                    .map(|segment| SegmentEntry {
                        cluster_id: segment.cluster_id,
                        segment_version: segment.segment_version,
                        segment_filename: segment.filename.clone(),
                        num_vectors: segment.num_vectors,
                        file_size: segment.file_size,
                        data_files: segment.data_files.clone(),
                        birth_version: segment.birth_version,
                    })
                    .collect();
                // `ResolvedIndex` predates commit-level coverage. When the
                // catalog has the compact commit-level list, carry it once on
                // a transient descriptor for the native reader's uncovered-file
                // fallback. Legacy descriptors retain their per-segment lists.
                if let Some(coverage) = view.covered_files.as_deref()
                    && !coverage.is_empty()
                    && let Some(segment) = segments.first_mut()
                {
                    segment.data_files =
                        coverage.iter().map(|file| file.path.clone()).collect();
                }
                resolved_shards.push(ResolvedIndex {
                    kind: IndexKind::Vector,
                    index_prefix: index_prefix.to_string(),
                    commit_id: view.commit_id,
                    generation: view.generation,
                    version: view.version,
                    header: view.header.clone(),
                    segments: serde_json::to_value(&segments).map_err(|error| {
                        DataFusionError::External(
                            rootcause::report!(
                                "failed to serialize vector index segments: {}",
                                error
                            )
                            .into_boxed_error(),
                        )
                    })?,
                    mutation_head: view.mutation_head.clone(),
                    mutation_records: view.mutation_records,
                });
            }
        }

        let mut builder = LakeSoulIOConfigBuilder::default()
            .with_files(file_uris)
            .with_primary_keys(self.primary_keys.clone())
            .with_schema(Arc::clone(read_schema))
            .with_prefix(table_prefix)
            // Phase 2 narrows the second read to the rows ranking kept.
            .with_filters(filters)
            // Push the candidate pk filter into the file scans so the merge
            // only sees the (few) matching rows instead of every row of every
            // file.  DataFusion still re-applies the filter above for
            // correctness (our pushdown is best-effort/Inexact).
            .with_option(lakesoul_io::config::OPTION_KEY_FILE_FILTER_PUSHDOWN, "true");
        // Every reader phase retains the same explicit identity, including
        // filtered reads and deferred payload configs that do not probe again.
        if let Some(identity) = shard_identity {
            builder = builder.with_option(
                OPTION_KEY_VECTOR_SHARD_IDENTITY,
                serde_json::to_string(identity)
                    .map_err(|error| DataFusionError::External(Box::new(error)))?,
            );
        }
        if !self.cdc_column.is_empty() {
            // CDC delete tombstones must be dropped after the merge, so the
            // native reader applies `cdc_column != 'delete'`.
            builder = builder.with_option(
                lakesoul_io::config::OPTION_KEY_CDC_COLUMN,
                self.cdc_column.clone(),
            );
        }

        if !self.partition_cols.is_empty() {
            let partition_schema = Arc::new(Schema::new(
                self.partition_cols
                    .iter()
                    .map(|(name, ty)| {
                        arrow::datatypes::Field::new(name, ty.clone(), true)
                    })
                    .collect::<Vec<_>>(),
            ));
            // The native reader derives its partition schema from the config's
            // range-partition list, then fills the values from
            // `default_column_value`.  Registering only the partition schema
            // left that list empty, so the reader stripped the partition
            // columns and partitioned vector scans failed the projection with
            // `Unable to get field named <partition>`.
            builder = builder
                .with_range_partitions(
                    self.partition_cols
                        .iter()
                        .map(|(name, _)| name.clone())
                        .collect(),
                )
                .with_partition_schema(partition_schema);
            for ((name, _), value) in self.partition_cols.iter().zip(partition_values) {
                builder = builder
                    .with_default_column_value(name.clone(), scalar_to_string(value));
            }
        }

        let mut has_path_style_config = false;
        for (k, v) in &self.object_store_options {
            if k == "fs.s3a.path.style.access" {
                has_path_style_config = true;
            }
            builder = builder.with_object_store_option(k.clone(), v.clone());
        }
        if !has_path_style_config {
            builder = builder.with_object_store_option(
                "fs.s3a.path.style.access".to_string(),
                "true".to_string(),
            );
        }

        if search {
            // Exact mode fetches extra candidates per bucket so the global sort
            // above has margin against the approximate within-shard ranking;
            // index-only mode needs each bucket's top-k only (with a small margin
            // when a filter above the scan can drop candidates) because the
            // ordering comes from the index itself.  Either way the physical
            // `Limit` trims back to top_k.
            let candidates_per_bucket = self.vector_search.candidates_per_bucket();
            let primary_metric = self
                .vector_search
                .columns
                .first()
                .map(|column| column.metric.clone())
                .unwrap_or_else(|| "L2".to_string());
            builder = builder
                .with_resolved_index_shards(resolved_shards)
                .with_index_leases(leases)
                .with_option(
                    OPTION_KEY_VECTOR_SEARCH_TOP_K,
                    candidates_per_bucket.to_string(),
                )
                .with_option(OPTION_KEY_VECTOR_SEARCH_NPROBE, nprobe.to_string())
                .with_option(
                    OPTION_KEY_VECTOR_SEARCH_PARALLELISM,
                    parallelism.max(1).to_string(),
                )
                .with_option(OPTION_KEY_VECTOR_SEARCH_METRIC, primary_metric);
            if self.vector_search.is_single() {
                // Keep the single-column shorthand: it is the documented reader
                // option pair and the fastest path through the option parser.
                let column = &self.vector_search.columns[0];
                builder = builder
                    .with_option(OPTION_KEY_VECTOR_SEARCH_COLUMN, column.column.clone())
                    .with_option(
                        OPTION_KEY_VECTOR_SEARCH_QUERY,
                        column.query_csv.clone(),
                    );
            } else {
                // Several columns: the reader intersects the per-column candidate
                // sets and fuses the distances (index-only ordering) or narrows
                // the scan and lets the exact Sort above re-rank the candidates.
                let requests: Vec<serde_json::Value> = self
                    .vector_search
                    .columns
                    .iter()
                    .map(|column| {
                        serde_json::json!({
                            "column": column.column,
                            "query": column.query_csv,
                            "top_k": candidates_per_bucket,
                            "weight": column.weight,
                            "metric": column.metric,
                        })
                    })
                    .collect();
                builder = builder.with_option(
                    OPTION_KEY_VECTOR_SEARCH_REQUESTS,
                    serde_json::Value::Array(requests).to_string(),
                );
            }
            if self.vector_search.order_by && self.vector_search.is_single() {
                // Single-column index-only ordering: the reader appends the
                // index distance per candidate row and the vector column drops
                // out of the scan.  Fusion keeps the reader in candidate mode:
                // the distance of only one column cannot order the weighted
                // sum, so the exec ranks the union by the stored vectors.
                builder = builder
                    .with_option(OPTION_KEY_VECTOR_SEARCH_ORDER_BY, "true".to_string());
            }
        }
        Ok(builder.build())
    }

    /// Schema handed to extra native-reader passes (deferred payload,
    /// ranked-row payload, filtered candidates).  A partitioned read must
    /// keep its partition columns here: the reader resolves every configured
    /// range partition against this schema before filling its value from the
    /// file group.
    fn reader_schema(&self) -> SchemaRef {
        if self.partition_cols.is_empty() {
            return Arc::clone(&self.file_schema);
        }
        // The projection may not reference every partition column (e.g. a
        // fusion query that selects only the primary key), but the native
        // reader resolves its range-partition schema against the schema it is
        // handed.  Add any missing partition columns here; the batches are
        // projected back to `self.schema` before they leave the exec.
        let mut fields = self.candidate_schema.fields().to_vec();
        for (name, data_type) in &self.partition_cols {
            if !fields.iter().any(|field| field.name() == name) {
                fields.push(Arc::new(arrow::datatypes::Field::new(
                    name,
                    data_type.clone(),
                    true,
                )));
            }
        }
        Arc::new(Schema::new_with_metadata(
            fields,
            self.candidate_schema.metadata().clone(),
        ))
    }

    /// The columns the ranking needs: the primary keys, the searched vector
    /// columns and the CDC column the merge reads.
    fn ranking_columns(&self) -> std::collections::HashSet<String> {
        let mut names: std::collections::HashSet<String> =
            self.primary_keys.iter().cloned().collect();
        for column in &self.vector_search.columns {
            names.insert(column.column.clone());
        }
        if !self.cdc_column.is_empty() {
            names.insert(self.cdc_column.clone());
        }
        names
    }

    /// Projected columns that are not needed to rank a candidate.
    fn payload_columns(&self) -> Vec<String> {
        let ranking = self.ranking_columns();
        self.file_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .filter(|name| !ranking.contains(name))
            .collect()
    }

    /// The file schema reduced to the ranking columns, in schema order.
    fn ranking_schema(&self) -> SchemaRef {
        let ranking = self.ranking_columns();
        let fields: Vec<arrow::datatypes::Field> = self
            .file_schema
            .fields()
            .iter()
            .filter(|field| ranking.contains(field.name()))
            .map(|field| field.as_ref().clone())
            .collect();
        Arc::new(Schema::new_with_metadata(
            fields,
            self.file_schema.metadata().clone(),
        ))
    }

    /// Rows the scan keeps before fetching payload: the plan's limit (or the
    /// limit the pushdown rule matched) plus a margin for ties and float
    /// differences between the ranking here and the sort above.
    fn keep_rows(&self) -> usize {
        let target = self.fetch_limit.unwrap_or(0).max(self.vector_search.top_k);
        // `narrow` is the rule's guarantee that nothing filters rows between
        // this scan and the sort/limit above it, and the exact paths rank
        // every candidate by its exact distance before keeping any, so the
        // target rows are already the answer.  Only a non-narrow plan needs
        // the margin for rows a filter above may still drop.
        if self.vector_search.narrow {
            return target;
        }
        target.saturating_mul(2).saturating_add(16)
    }

    /// True when the payload columns can be fetched after ranking: a limit is
    /// known, nothing filters rows between the scan and the sort, the payload
    /// is not empty and the session has not turned it off.
    fn defers_payload(
        &self,
        session_config: &datafusion::execution::config::SessionConfig,
    ) -> bool {
        let enabled = session_config
            .options()
            .extensions
            .get::<LakeSoulVectorSearchConfig>()
            .map(|options| options.deferred_payload)
            .unwrap_or(true);
        if !(enabled && self.vector_search.narrow && !self.payload_columns().is_empty()) {
            return false;
        }
        if self.keep_rows() == 0 {
            return false;
        }
        if self.vector_search.order_by {
            // Index-only ordering ranks on the index distance the reader
            // appends, whatever the projected schema holds.
            return true;
        }
        // The exact ranking happens in this process and must agree with the
        // sort above; anything it cannot compute exactly keeps the
        // single-read path.
        self.exact_ranking_matches_sort()
    }

    /// True when the exact re-rank the sort above performs can be computed
    /// here instead: one L2 or IP metric for every searched column, and every
    /// searched column stored as a float list.
    fn exact_ranking_matches_sort(&self) -> bool {
        let metric = self.vector_search.columns[0].metric.as_str();
        if !(metric.eq_ignore_ascii_case("L2") || metric.eq_ignore_ascii_case("IP")) {
            return false;
        }
        if self
            .vector_search
            .columns
            .iter()
            .any(|column| !column.metric.eq_ignore_ascii_case(metric))
        {
            return false;
        }
        self.vector_search.columns.iter().all(|column| {
            self.file_schema
                .field_with_name(&column.column)
                .map(|field| is_float_list(field.data_type()))
                .unwrap_or(false)
        })
    }

    /// True when the candidates can be ranked and cut down to the rows the
    /// plan's limit may return, even without payload columns to fetch.
    ///
    /// The distance computed here is the same L2/IP distance as the sort
    /// expression above, and [`Self::exact_ranking_matches_sort`] has ruled
    /// out every case where the two could disagree; nothing filters rows
    /// between this scan and that sort (`narrow`), so the kept subset is the
    /// subset the sort would keep anyway.
    fn trims_exact_candidates(&self) -> bool {
        !self.vector_search.order_by
            && self.vector_search.narrow
            && self.keep_rows() > 0
            && self.exact_ranking_matches_sort()
    }

    /// Build one reader config per bucket group.
    ///
    /// The shard commits of every bucket are resolved with a single catalog
    /// round trip: resolving one shard per group used to cost one round trip
    /// per bucket and dominated this phase of a query.
    fn build_configs(
        &self,
        read_schema: &SchemaRef,
        filters: Vec<datafusion::logical_expr::Expr>,
        nprobe: usize,
        parallelism: usize,
    ) -> DFResult<Vec<LakeSoulIOConfig>> {
        // In verified mode an unproven index must not narrow the fallback's
        // candidates: resolve the full MOR source and compute its distances.
        self.build_configs_with(
            read_schema,
            filters,
            nprobe,
            parallelism,
            !self.verified_source_mode,
        )
    }

    /// [`Self::build_configs`] with control over whether the reader searches
    /// the vector index (`search = false` reads exactly the rows the filters
    /// selected, for the filtered fast path).
    fn build_configs_with(
        &self,
        read_schema: &SchemaRef,
        filters: Vec<datafusion::logical_expr::Expr>,
        nprobe: usize,
        parallelism: usize,
        search: bool,
    ) -> DFResult<Vec<LakeSoulIOConfig>> {
        self.build_configs_with_resolved(
            read_schema,
            filters,
            nprobe,
            parallelism,
            search,
            None,
        )
    }

    /// Build reader configs from an already verified and pinned snapshot. The
    /// caller keeps the snapshot guard alive for the duration of the read, so
    /// candidate searches do not re-resolve a potentially different head
    /// between proof validation and index probing.
    fn build_configs_from_snapshot(
        &self,
        snapshot: &CachedSnapshot,
        read_schema: &SchemaRef,
        filters: Vec<datafusion::logical_expr::Expr>,
        nprobe: usize,
        parallelism: usize,
    ) -> DFResult<Vec<LakeSoulIOConfig>> {
        let views = ResolvedShards {
            views: snapshot
                .shards
                .iter()
                .map(|slot| (slot.prefix.clone(), Some(Arc::clone(&slot.view))))
                .collect(),
        };
        let leases_by_prefix = snapshot
            .verified_read_guard
            .as_ref()
            .map(|guard| {
                let checked = checked_vector_lease(Arc::clone(guard));
                views
                    .views
                    .keys()
                    .map(|prefix| (prefix.clone(), vec![Arc::clone(&checked)]))
                    .collect()
            })
            .unwrap_or_default();
        self.build_configs_with_resolved(
            read_schema,
            filters,
            nprobe,
            parallelism,
            true,
            Some((&views, &leases_by_prefix)),
        )
    }

    fn build_configs_with_resolved(
        &self,
        read_schema: &SchemaRef,
        filters: Vec<datafusion::logical_expr::Expr>,
        nprobe: usize,
        parallelism: usize,
        search: bool,
        pre_resolved: Option<PinnedReaderViews<'_>>,
    ) -> DFResult<Vec<LakeSoulIOConfig>> {
        let groups = self
            .file_groups
            .iter()
            .enumerate()
            .map(|(index, group)| self.group_files(index, group))
            .collect::<DFResult<Vec<_>>>()?;
        let mut prefixes: Vec<String> = groups
            .iter()
            .flat_map(|group| {
                group
                    .index_prefixes
                    .iter()
                    .map(|(prefix, _)| prefix.clone())
            })
            .collect();
        prefixes.sort_unstable();
        prefixes.dedup();
        let t_handoff = std::time::Instant::now();
        let mut handoff_ms = 0.0_f64;
        let mut resolve_ms = 0.0_f64;
        let (views, leases_by_prefix) = if let Some((views, leases)) = pre_resolved {
            (views.clone(), leases.clone())
        } else if search {
            #[cfg(test)]
            if self.reject_index_metadata {
                return Err(DataFusionError::Execution(
                    "test vector catalog fault".into(),
                ));
            }
            tokio::task::block_in_place(|| {
                handoff_ms = t_handoff.elapsed().as_secs_f64() * 1000.0;
                lakesoul_io::session::GLOBAL_RUNTIME.block_on(async {
                    let t_resolve = std::time::Instant::now();
                    let (views, guard) =
                        resolve_pinned_vector_views(&self.catalog, &prefixes).await?;
                    resolve_ms = t_resolve.elapsed().as_secs_f64() * 1000.0;
                    // Cache metadata may hide lazy cluster I/O: every resolved CID
                    // is pinned before it is handed to any native reader.
                    let checked = checked_vector_lease(guard);
                    let leases = views
                        .views
                        .iter()
                        .filter(|(_, view)| view.is_some())
                        .map(|(prefix, _)| (prefix.clone(), vec![Arc::clone(&checked)]))
                        .collect();
                    Ok::<_, DataFusionError>((views, leases))
                })
            })?
        } else {
            // Native MOR/full payload reads never probe the index. Index churn
            // or unavailability must not obstruct the already selected source.
            (
                ResolvedShards {
                    views: std::collections::HashMap::new(),
                },
                std::collections::HashMap::new(),
            )
        };
        let block_ms = t_handoff.elapsed().as_secs_f64() * 1000.0;
        let t_configs = std::time::Instant::now();
        let mut configs = Vec::with_capacity(self.file_groups.len());
        for ((_group, values), files) in self
            .file_groups
            .iter()
            .zip(&self.partition_values)
            .zip(groups)
        {
            let config = self.reader_config(
                &views,
                &leases_by_prefix,
                &files,
                values,
                nprobe,
                parallelism,
                read_schema,
                filters.clone(),
                search,
            )?;
            configs.push(config);
        }
        if std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok() {
            debug!(
                handoff_ms,
                resolve_ms,
                block_ms,
                configs_ms = t_configs.elapsed().as_secs_f64() * 1000.0,
                groups = configs.len(),
                "vector build_configs profile"
            );
        }
        Ok(configs)
    }

    /// True when the output of this scan is exactly primary-key columns of
    /// the index-only ordering.
    ///
    /// Anything else (a payload projection, an exact re-rank, a CDC change
    /// column, range partitions) needs the data files and keeps the reader
    /// path.
    fn index_only_eligible(&self) -> bool {
        // Escape hatch for A/B runs against the reader path
        // (`LAKESOUL_VECTOR_INDEX_ONLY=0`).
        if std::env::var("LAKESOUL_VECTOR_INDEX_ONLY").is_ok_and(|value| value == "0") {
            return false;
        }
        if !self.vector_search.order_by
            || !self.vector_search.is_single()
            || !self.partition_cols.is_empty()
        {
            return false;
        }
        let primary_keys: std::collections::HashSet<&str> =
            self.primary_keys.iter().map(String::as_str).collect();
        self.schema
            .fields()
            .iter()
            .all(|field| primary_keys.contains(field.name().as_str()))
    }

    fn verified_source_index_only_eligible(&self) -> bool {
        self.verified_source_mode
            && self.index_only_eligible()
            && self.filter.is_none()
            // A CDC table always carries a defensive cdc_filter for reader
            // fallbacks; an index-only path may ignore it only after the
            // verified proof attests cdc_visibility_complete.
            && self.vector_search.filter.is_none()
    }

    /// Identity of the snapshot this scan reads.
    ///
    /// The file groups are the rows the plan can return, and the searched
    /// columns plus the ordering decide which shards serve them; data files are
    /// immutable, so two scans with this key read the same rows from the same
    /// shards.
    fn snapshot_key(&self, expected_key_kind: u64) -> String {
        let mut key = String::with_capacity(256);
        key.push_str(self.object_store_url.as_str());
        key.push('\u{0}');
        key.push_str(&format!("{expected_key_kind:016x}"));
        key.push('\u{0}');
        key.push_str(&format!("epoch={:016x}", self.vector_index_epoch));
        key.push_str(if self.verified_source_mode {
            "\0source-proof=1"
        } else {
            "\0source-proof=0"
        });
        key.push('\u{0}');
        if let Some(source) = &self.query_source {
            key.push_str(&source.cache_key());
            key.push('\u{0}');
        }
        key.push(if self.vector_search.order_by {
            '1'
        } else {
            '0'
        });
        for column in &self.vector_search.columns {
            key.push('\u{0}');
            key.push_str(&column.column);
            key.push('\u{2}');
            key.push_str(&column.metric);
        }
        if let Some(identities) = &self.shard_identities {
            key.push('\u{3}');
            for identity in identities {
                key.push_str(&format!("{identity:?}"));
                key.push('\u{0}');
            }
        }
        for group in &self.file_groups {
            key.push('\u{1}');
            for file in group {
                key.push('\u{0}');
                key.push_str(file.object_meta.location.as_ref());
            }
        }
        key
    }

    /// Re-run the coverage proof on a cached snapshot.
    ///
    /// The cache never bypasses the proof: a cached commit is only served while
    /// it still covers exactly the files the plan reads.
    fn snapshot_covered(
        &self,
        snapshot: &CachedSnapshot,
        expected_prefixes: &[String],
        cdc_free: bool,
        keys_only: bool,
    ) -> bool {
        if snapshot.shards.len() != expected_prefixes.len() {
            return false;
        }
        if snapshot
            .shards
            .iter()
            .zip(expected_prefixes)
            .any(|(slot, prefix)| &slot.prefix != prefix)
        {
            return false;
        }
        // The candidate path reads its rows again, so it only needs the
        // coverage part of the proof: the loaded shard already masks the
        // mutation chain (those keys never become candidates) and CDC
        // tombstones are dropped by the merge-on-read read plus the change
        // predicate.
        snapshot.shards.iter().all(|slot| {
            let covered: Vec<&str> = slot.covered.iter().map(String::as_str).collect();
            if cdc_free {
                if keys_only {
                    crate::vector_batch::can_skip_candidate_verification(
                        self.cdc_column.as_str(),
                        &slot.files,
                        &covered,
                    )
                } else {
                    crate::vector_batch::can_skip_verification(
                        self.cdc_column.as_str(),
                        slot.view.mutation_head.is_none(),
                        slot.view.mutation_records,
                        &slot.files,
                        &covered,
                    )
                }
            } else {
                crate::vector_batch::candidate_files_covered(&slot.files, &covered)
            }
        })
    }

    /// The full definition, ordered UUIDs, file groups, identities, key layout,
    /// epoch and store namespace are in `cache_key`. Cold construction validates
    /// immutable source evidence completely; a hit rechecks dynamic primary
    /// metadata and its live read lease instead of reparsing every source URI.
    fn snapshot_source_current(
        &self,
        snapshot: &CachedSnapshot,
        groups: &[GroupFiles],
        heads: &std::collections::HashMap<String, IndexSourceHeadToken>,
        cache_key: &str,
    ) -> bool {
        if snapshot.key != cache_key
            || !self.verified_source_index_only_eligible()
            || snapshot
                .verified_read_guard
                .as_ref()
                .is_none_or(|guard| guard.ensure_valid().is_err())
        {
            return false;
        }
        let mut shard_index = 0usize;
        for group in groups {
            for (prefix, _) in &group.index_prefixes {
                let Some(slot) = snapshot.shards.get(shard_index) else {
                    return false;
                };
                let (Some(head), Some(proof)) =
                    (heads.get(prefix), slot.source_proof.as_ref())
                else {
                    return false;
                };
                let expected_native_version = slot
                    .pending_tail
                    .as_ref()
                    .map_or(proof.source_partition_version, |tail| tail.source_version);
                if slot.prefix != *prefix
                    || !verified_source_bound_head_matches(
                        self.vector_index_epoch,
                        expected_native_version,
                        slot.view.as_ref(),
                        proof,
                        head,
                    )
                {
                    return false;
                }
                if let Some(tail) = &slot.pending_tail {
                    let budget = crate::vector_pending_tail::TailBudget::default();
                    if !self.pending_tail_eligible()
                        || tail.rows > budget.rows
                        || tail.input_bytes > budget.input_bytes
                        || tail.memory_bytes > budget.decoded_bytes
                        || head.current_partition_version != Some(tail.source_version)
                        || tail
                            .target_files
                            .len()
                            .checked_sub(proof.source_files.len())
                            .is_none_or(|count| count > budget.files)
                    {
                        return false;
                    }
                } else if head.current_partition_version
                    != Some(proof.source_partition_version)
                {
                    return false;
                }
                shard_index += 1;
            }
        }
        shard_index == snapshot.shards.len()
    }

    /// Answer a primary-key-only projection from the index keys alone.
    ///
    /// When the plan ranks on the index distance (`rerank = 'index'`), the
    /// output holds nothing but primary-key columns, and every shard's commit
    /// provably covers its snapshot (no mutation chain, no CDC change column,
    /// no active file outside the commit), the candidate rows *are* the keys
    /// the index returned: no data file has to be opened, scanned or merged.
    /// This is the single-query counterpart of the snapshot batch entry and
    /// it removes the per-bucket reader setup (a DataFusion session and a
    /// physical plan per bucket) from the query path.
    ///
    /// Returns `Ok(None)` whenever a condition cannot be proven.  The caller
    /// then runs the regular reader path, so correctness never depends on the
    /// fast path being taken.
    /// Probe the resolved snapshot through the native batch worker windows.
    ///
    /// Returns `None` when the session is not distributed or the window
    /// preflight cannot run, so the caller falls back to the local probe.
    #[allow(clippy::too_many_arguments)]
    async fn distributed_index_only_hits(
        &self,
        snapshot: &Arc<CachedSnapshot>,
        store: &Arc<dyn object_store::ObjectStore>,
        query: &[f32],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
        context: &Arc<TaskContext>,
    ) -> DFResult<Option<Vec<VectorHit>>> {
        use crate::vector_batch::native::{
            NativeBatchOptions, NativeBatchShardDescriptor, NativeBatchSnapshot,
            NativeBatchSnapshotDescriptor,
        };
        let Some(guard) = snapshot.verified_read_guard.as_ref() else {
            return Ok(None);
        };
        let column = &self.vector_search.columns[0];
        let mut shards = Vec::with_capacity(snapshot.shards.len());
        for slot in &snapshot.shards {
            let view = &slot.view;
            let (segments, coverage) = crate::vector_batch::segments_with_coverage(view);
            shards.push(NativeBatchShardDescriptor {
                index_prefix: slot.prefix.clone(),
                commit_id: view.commit_id,
                generation: view.generation,
                version: view.version,
                header: view.header.clone(),
                segments,
                files: slot.files.clone(),
                coverage,
                mutation_head: view.mutation_head.clone(),
                mutation_records: view.mutation_records,
            });
        }
        let shard_count = shards.len();
        let descriptor = NativeBatchSnapshotDescriptor {
            table_id: String::new(),
            // Workers parse this URL to pick the object store (scheme+bucket)
            // they already registered from their CLI options; the file list is
            // carried per shard below.
            table_path: self.object_store_url.as_str().to_string(),
            column: column.column.clone(),
            cdc_column: String::new(),
            epoch: 0,
            dim: query.len(),
            metric: column.metric.clone(),
            schema: Schema::new(vec![arrow::datatypes::Field::new(
                "id",
                DataType::Int64,
                false,
            )]),
            partitions: Vec::new(),
            shards,
            read_lease_id: Some(guard.lease_id.to_string()),
        };
        let worker_snapshot = NativeBatchSnapshot::from_descriptor(
            descriptor,
            Arc::clone(store),
            &self.catalog,
        )
        .await?;
        let options = NativeBatchOptions {
            // The local probe keeps `top_k` candidates per shard; ask the
            // distributed window for the union so the downstream merge and
            // exact re-rank observe the same candidate order.
            top_k: top_k.saturating_mul(shard_count.max(1)),
            nprobe,
            exact: false,
            exact_overfetch: self.vector_search.overfetch.max(1),
            parallelism,
            io_concurrency: 4,
            memory_bytes: 64 * 1024 * 1024,
        };
        let hits = crate::vector_batch::distributed::maybe_search_distributed_window(
            worker_snapshot,
            std::slice::from_ref(&query.to_vec()),
            &options,
            Arc::clone(context),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await?;
        let Some(mut per_query) = hits else {
            return Ok(None);
        };
        let Some(best) = per_query.pop() else {
            return Ok(None);
        };
        let ids: Vec<i64> = best.iter().map(|hit| hit.id).collect();
        let batch = arrow::record_batch::RecordBatch::try_new(
            Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
                "id",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(arrow::array::Int64Array::from(ids))],
        )?;
        let layout =
            KeyLayout::from_schema(self.file_schema.as_ref(), &self.primary_keys)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let codec = KeyCodec::new(layout)
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let keys = codec
            .encode_batch(&batch)
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        // `NativeBatchHit.distance` is always "lower is better": it is the
        // L2 distance or the negated inner product. The local downstream merge
        // consumes the raw index score (higher is better for IP), so invert
        // exactly as `finalize_hits` did.
        let is_l2 = column.metric.eq_ignore_ascii_case("L2");
        Ok(Some(
            best.into_iter()
                .zip(keys)
                .map(|(hit, key)| VectorHit {
                    key,
                    score: if is_l2 {
                        (hit.distance * hit.distance) as f32
                    } else {
                        -(hit.distance as f32)
                    },
                    version: 0,
                    birth_version: 0,
                })
                .collect(),
        ))
    }

    fn try_index_only_batches(
        &self,
        context: &Arc<TaskContext>,
        nprobe: usize,
        parallelism: usize,
    ) -> DFResult<Option<Vec<arrow::record_batch::RecordBatch>>> {
        if !self.index_only_eligible()
            || (self.verified_source_mode && !self.verified_source_index_only_eligible())
        {
            return Ok(None);
        }
        let store = context
            .runtime_env()
            .object_store(self.object_store_url.clone())
            .map_err(|error| {
                DataFusionError::External(
                    rootcause::report!("failed to get object store: {}", error)
                        .into_boxed_error(),
                )
            })?;
        let t_handoff = std::time::Instant::now();
        let mut handoff_ms = 0.0_f64;
        let batches = tokio::task::block_in_place(|| {
            handoff_ms = t_handoff.elapsed().as_secs_f64() * 1000.0;
            lakesoul_io::session::GLOBAL_RUNTIME.block_on(async {
                    let timeout = crate::vector_budget::budget().search_timeout();
                    match tokio::time::timeout(
                        timeout,
                        self.index_only_batches_inner(
                            &store,
                            nprobe,
                            parallelism,
                            context,
                        ),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(_) => Err(DataFusionError::Execution(format!(
                            "vector_search_timeout: vector search exceeded {} ms;                              set LAKESOUL_VECTOR_SEARCH_TIMEOUT_MS to raise it",
                            timeout.as_millis()
                        ))),
                    }
                })
        });
        if std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok() {
            debug!(
                handoff_ms,
                total_ms = t_handoff.elapsed().as_secs_f64() * 1000.0,
                "vector index-only profile"
            );
        }
        batches
    }

    /// Async body of [`Self::try_index_only_batches`]; the caller has already
    /// checked [`Self::index_only_eligible`].
    async fn index_only_batches_inner(
        &self,
        store: &Arc<dyn object_store::ObjectStore>,
        nprobe: usize,
        parallelism: usize,
        context: &Arc<TaskContext>,
    ) -> DFResult<Option<Vec<arrow::record_batch::RecordBatch>>> {
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_inner = std::time::Instant::now();
        let layout =
            KeyLayout::from_schema(self.file_schema.as_ref(), &self.primary_keys)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let codec = KeyCodec::new(layout.clone())
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let expected_key_kind = layout.kind_hash();

        let groups = self
            .file_groups
            .iter()
            .enumerate()
            .map(|(index, group)| self.group_files(index, group))
            .collect::<DFResult<Vec<_>>>()?;
        let column = &self.vector_search.columns[0];
        let query =
            lakesoul_io::vector::search::parse_query_vector(&column.query_csv, None)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let top_k = self.vector_search.candidates_per_bucket();

        // A repeat query on the same file set reuses the shards the previous
        // one resolved; the coverage proof re-runs, so an unproven entry falls
        // back below.
        let t_search = std::time::Instant::now();
        let (snapshot, resolve_ms, snapshot_cached) = match self
            .expected_snapshot(
                store,
                &groups,
                expected_key_kind,
                true,
                Some(context),
                true,
                false,
            )
            .await?
        {
            Some(resolved) => resolved,
            None => return Ok(None),
        };
        let shards: Vec<LoadedShard> = snapshot
            .shards
            .iter()
            .map(|slot| slot.shard.clone())
            .collect();
        let load_ms = t_search.elapsed().as_secs_f64() * 1000.0;
        let has_tail = snapshot
            .shards
            .iter()
            .any(|slot| slot.pending_tail.is_some());
        let exclusions = has_tail.then(|| {
            snapshot
                .shards
                .iter()
                .map(|slot| {
                    slot.prepared_exclusions
                        .as_ref()
                        .map(|plan| ProbeExclusions::Prepared(Arc::clone(plan)))
                        .or_else(|| {
                            slot.pending_tail.as_ref().map(|tail| {
                                ProbeExclusions::Keyed(Arc::clone(&tail.excluded))
                            })
                        })
                })
                .collect::<Vec<_>>()
        });
        // Optional distributed probe: the shard windows of the native batch
        // path can answer this one query on the workers. Only the single
        // Int64-id, CDC-free, tail-free index-only shape is eligible; every
        // other shape, a session without workers, or a preflight failure falls
        // through to the local probe below unchanged.
        let t_probe = std::time::Instant::now();
        let distributed_hits = if std::env::var("LAKESOUL_VECTOR_DISTRIBUTED_PROBE")
            .is_ok_and(|value| value == "1")
            && !has_tail
            && self.cdc_column.is_empty()
            && self.primary_keys.len() == 1
            && self.primary_keys[0] == "id"
            && self
                .file_schema
                .field_with_name("id")
                .is_ok_and(|field| field.data_type() == &DataType::Int64)
            && self.vector_search.columns.len() == 1
            && context
                .session_config()
                .get_extension::<crate::vector_batch::distributed::NativeBatchDistribution>()
                .is_some()
        {
            self.distributed_index_only_hits(
                &snapshot,
                store,
                &query,
                top_k,
                nprobe,
                parallelism,
                context,
            )
            .await?
        } else {
            None
        };
        let mut per_shard = match distributed_hits {
            Some(hits) => vec![hits],
            None => {
                let probe_timer = self.diagnostic_timer(VectorDiagnostic::Probe);
                let probing = probe_shards_excluding(
                    &shards,
                    &query,
                    top_k,
                    nprobe,
                    parallelism,
                    exclusions.as_deref(),
                    snapshot.verified_read_guard.clone(),
                );
                // The probe owns cancellation and drains every admitted
                // blocking task before returning; dropping this future would
                // leave lazy I/O running.
                let result = probing.await;
                drop(probe_timer);
                match result {
                    Ok(hits) => hits,
                    Err(_) if has_tail => {
                        self.record_diagnostic(VectorDiagnostic::TailWorkFailed);
                        return Ok(None);
                    }
                    Err(error) => return Err(error),
                }
            }
        };
        if let Some(guard) = &snapshot.verified_read_guard {
            guard
                .ensure_valid()
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
        }
        for (hits, slot) in per_shard.iter_mut().zip(&snapshot.shards) {
            if let Some(tail) = &slot.pending_tail {
                let tail_hits = match tail.scores(&query, &column.metric, top_k) {
                    Ok(hits) => hits,
                    Err(_) => {
                        self.record_diagnostic(VectorDiagnostic::TailWorkFailed);
                        return Ok(None);
                    }
                };
                hits.extend(tail_hits);
            }
        }
        if self.verified_source_index_only_eligible() {
            datafusion::physical_plan::metrics::MetricBuilder::new(&self.metrics)
                .counter(
                    if has_tail {
                        "verified_source_index_with_tail"
                    } else {
                        "verified_source_index_only"
                    },
                    0,
                )
                .add(1);
            if has_tail {
                let (prepared_shards, reserved_bytes) = snapshot
                    .shards
                    .iter()
                    .filter_map(|slot| slot.prepared_exclusions.as_ref())
                    .fold((0, 0), |(count, bytes), plan| {
                        (count + 1, bytes + plan.reserved_bytes())
                    });
                let metrics = datafusion::physical_plan::metrics::MetricBuilder::new;
                metrics(&self.metrics)
                    .counter("pending_tail_prepared_shards", 0)
                    .add(prepared_shards);
                metrics(&self.metrics)
                    .counter("pending_tail_prepared_reserved_bytes", 0)
                    .add(reserved_bytes);
                metrics(&self.metrics)
                    .counter("pending_tail_snapshot_cache_hit", 0)
                    .add(snapshot_cached as usize);
                datafusion::physical_plan::metrics::MetricBuilder::new(&self.metrics)
                    .counter("pending_tail_rows", 0)
                    .add(
                        snapshot
                            .shards
                            .iter()
                            .filter_map(|slot| slot.pending_tail.as_ref())
                            .map(|tail| tail.rows)
                            .sum(),
                    );
                datafusion::physical_plan::metrics::MetricBuilder::new(&self.metrics)
                    .counter("pending_tail_input_bytes", 0)
                    .add(
                        snapshot
                            .shards
                            .iter()
                            .filter_map(|slot| slot.pending_tail.as_ref())
                            .map(|tail| tail.input_bytes as usize)
                            .sum(),
                    );
            }
        }
        let probe_ms = t_probe.elapsed().as_secs_f64() * 1000.0;
        let candidates_total = per_shard.iter().map(|hits| hits.len()).sum::<usize>();
        let descending = !column.metric.eq_ignore_ascii_case("L2");
        let mut best: std::collections::HashMap<IndexKey, f32> =
            std::collections::HashMap::with_capacity(candidates_total);
        for hits in per_shard.into_iter().flatten() {
            // The index score is a distance for L2 and a dot product for IP:
            // the better of two entries is the smaller distance or the larger
            // dot product.
            best.entry(hits.key)
                .and_modify(|score| {
                    *score = if descending {
                        score.max(hits.score)
                    } else {
                        score.min(hits.score)
                    }
                })
                .or_insert(hits.score);
        }
        let mut ranked: Vec<(f32, IndexKey)> =
            best.into_iter().map(|(key, score)| (score, key)).collect();
        let compare = |left: &(f32, IndexKey), right: &(f32, IndexKey)| {
            let order = left
                .0
                .partial_cmp(&right.0)
                .unwrap_or(std::cmp::Ordering::Equal);
            let order = if descending { order.reverse() } else { order };
            order.then_with(|| left.1.cmp(&right.1))
        };
        if ranked.is_empty() {
            return Ok(Some(Vec::new()));
        }
        // Index-only ordering: the plan above keeps at most `top_k` rows, and
        // with no filter between the scan and that limit (`narrow`) nothing can
        // drop a candidate, so only the leading rows need to be ordered and
        // decoded.  Partitioning first keeps the cost of the candidate scan
        // linear in the candidate count instead of sorting all of it.
        let output_rows = if self.vector_search.narrow {
            self.vector_search.top_k.max(1).min(ranked.len())
        } else {
            ranked.len()
        };
        if output_rows < ranked.len() {
            ranked.select_nth_unstable_by(output_rows - 1, compare);
            ranked.truncate(output_rows);
        }
        ranked.sort_by(compare);
        let candidates = ranked.len();
        let keys: Vec<IndexKey> = ranked.into_iter().map(|(_, key)| key).collect();
        let decoded = codec
            .decode(&keys)
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for field in self.schema.fields() {
            let position = self
                .primary_keys
                .iter()
                .position(|key| key == field.name())
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "primary key column '{}' is missing from the index key layout",
                        field.name()
                    ))
                })?;
            columns.push(Arc::clone(&decoded[position]));
        }
        if profile {
            eprintln!(
                "[index-only] resolve_ms={:.1} load_ms={:.1} probe_ms={:.1} candidates={} shards={} snapshot_cached={} total_ms={:.1}",
                resolve_ms,
                load_ms,
                probe_ms,
                candidates,
                shards.len(),
                snapshot_cached,
                t_inner.elapsed().as_secs_f64() * 1000.0
            );
            debug!(
                resolve_ms,
                load_ms,
                probe_ms,
                candidates,
                shards = shards.len(),
                snapshot_cached,
                total_ms = t_inner.elapsed().as_secs_f64() * 1000.0,
                "vector index-only inner profile"
            );
        }
        snapshot
            .verified_read_guard
            .as_ref()
            .expect("snapshot CIDs are pinned")
            .ensure_valid()
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        Ok(Some(vec![arrow::record_batch::RecordBatch::try_new(
            Arc::clone(&self.schema),
            columns,
        )?]))
    }

    /// Resolve (or reuse) the index shards that cover this scan's snapshot.
    ///
    /// Returns the snapshot, the time spent resolving it and whether it came
    /// from the per-file-set cache.  `None` means the resolved commits cannot
    /// be proven to cover exactly the files the plan reads (or carry a
    /// mutation/CDC chain), so the caller has to use the reader path.
    async fn expected_snapshot(
        &self,
        store: &Arc<dyn object_store::ObjectStore>,
        groups: &[GroupFiles],
        expected_key_kind: u64,
        cdc_free: bool,
        tail_context: Option<&Arc<TaskContext>>,
        keys_only: bool,
        allow_non_index_only: bool,
    ) -> DFResult<Option<(Arc<CachedSnapshot>, f64, bool)>> {
        let _snapshot_timer = self.diagnostic_timer(VectorDiagnostic::Snapshot);
        match self
            .expected_snapshot_attempt(
                store,
                groups,
                expected_key_kind,
                cdc_free,
                tail_context,
                keys_only,
                allow_non_index_only,
                false,
            )
            .await
        {
            Err(error) if index_pin_conflict(&error) => {
                self.record_diagnostic(VectorDiagnostic::PinConflict);
                // Retry the complete set and every source/coverage proof; do
                // not substitute newer views into an already validated subset.
                match self
                    .expected_snapshot_attempt(
                        store,
                        groups,
                        expected_key_kind,
                        cdc_free,
                        tail_context,
                        keys_only,
                        allow_non_index_only,
                        true,
                    )
                    .await
                {
                    Err(error) if index_pin_conflict(&error) => {
                        self.record_diagnostic(VectorDiagnostic::PinConflict);
                        self.record_diagnostic(VectorDiagnostic::PinUnusable);
                        Ok(None)
                    }
                    result => result,
                }
            }
            result => result,
        }
    }

    async fn expected_snapshot_attempt(
        &self,
        store: &Arc<dyn object_store::ObjectStore>,
        groups: &[GroupFiles],
        expected_key_kind: u64,
        cdc_free: bool,
        tail_context: Option<&Arc<TaskContext>>,
        keys_only: bool,
        allow_non_index_only: bool,
        force_fresh: bool,
    ) -> DFResult<Option<(Arc<CachedSnapshot>, f64, bool)>> {
        let cache_key = format!(
            "{}\0store={:p}",
            self.snapshot_key(expected_key_kind),
            Arc::as_ptr(store)
        );
        let expected_prefixes = groups
            .iter()
            .flat_map(|group| {
                group
                    .index_prefixes
                    .iter()
                    .map(|(prefix, _)| prefix.clone())
            })
            .collect::<Vec<_>>();
        let mut prefixes = expected_prefixes.clone();
        prefixes.sort_unstable();
        prefixes.dedup();
        // CDC tables need the verified source path for both index-only and
        // exact re-rank. Non-CDC exact queries keep their existing coverage
        // gate, while CDC exact queries may only proceed after the proof
        // attests CDC visibility completeness.
        let cdc_verified_exact = !self.cdc_column.is_empty()
            && self.verified_source_mode
            && !self.vector_search.order_by
            && self.vector_search.narrow;
        let verified = (cdc_free
            && (self.verified_source_index_only_eligible() || cdc_verified_exact))
            || (self.verified_source_mode && allow_non_index_only);
        let source_store = if verified {
            Some(self.catalog.source_store().await)
        } else {
            None
        };
        let heads = if let Some(source) = &source_store {
            let _heads_timer = self.diagnostic_timer(VectorDiagnostic::Heads);
            match source.head_tokens(&prefixes).await {
                Ok(heads) => heads,
                Err(_) => {
                    self.record_diagnostic(VectorDiagnostic::HeadReadFailed);
                    return Ok(None);
                }
            }
        } else {
            std::collections::HashMap::new()
        };
        if !force_fresh
            && snapshot_cache_enabled()
            && let Some(entry) = snapshot_cache_get(&cache_key)
        {
            if verified {
                if self.snapshot_source_current(&entry, groups, &heads, &cache_key) {
                    self.record_diagnostic(VectorDiagnostic::SnapshotHit);
                    return Ok(Some((entry, 0.0, true)));
                }
            } else if entry
                .verified_read_guard
                .as_ref()
                .is_some_and(|guard| guard.ensure_valid().is_ok())
                && !entry.shards.iter().any(|slot| slot.pending_tail.is_some())
                && self.snapshot_covered(&entry, &expected_prefixes, cdc_free, keys_only)
            {
                self.record_diagnostic(VectorDiagnostic::SnapshotHit);
                return Ok(Some((entry, 0.0, true)));
            }
        }
        self.record_diagnostic(VectorDiagnostic::SnapshotMiss);
        let view_resolve_timer = self.diagnostic_timer(VectorDiagnostic::ViewResolve);
        let t_resolve = std::time::Instant::now();
        let mut views = fresh_vector_views(&self.catalog, &prefixes, force_fresh)
            .await?
            .views;
        // A metadata-cache TTL must not prolong index lag after a newer exact
        // publication is already visible through the primary head token.
        if verified
            && prefixes.iter().any(|prefix| {
                heads.get(prefix).is_some_and(|head| {
                    views
                        .get(prefix)
                        .and_then(Option::as_ref)
                        .is_none_or(|view| view.commit_id != head.commit_id)
                })
            })
        {
            // Preserve the dynamic R3 head fence, refreshing the complete set
            // instead of mixing a cached subset with newly resolved CIDs.
            views = fresh_vector_views(&self.catalog, &prefixes, true)
                .await?
                .views;
        }
        let resolve_ms = t_resolve.elapsed().as_secs_f64() * 1000.0;
        drop(view_resolve_timer);
        let batch_proofs = if self.batch_source_proofs_enabled {
            if let Some(source) = &source_store {
                let ids = groups
                    .iter()
                    .flat_map(|group| &group.index_prefixes)
                    .map(|(prefix, _)| {
                        views
                            .get(prefix)
                            .and_then(Option::as_ref)
                            .map(|view| view.commit_id)
                    })
                    .collect::<Option<Vec<_>>>();
                let Some(ids) = ids else {
                    self.record_diagnostic(VectorDiagnostic::IndexHeadMissing);
                    return Ok(None);
                };
                let _proof_timer = self.diagnostic_timer(VectorDiagnostic::ProofLookup);
                match source.lookup_many(&ids).await {
                    Ok(proofs) => Some(proofs),
                    Err(_) => {
                        self.record_diagnostic(VectorDiagnostic::SourceProofMismatch);
                        return Ok(None);
                    }
                }
            } else {
                None
            }
        } else {
            None
        };
        type Request = (
            String,
            Vec<String>,
            Arc<IndexCommitView<VectorSegmentEntry>>,
            Option<Vec<lakesoul_metadata::transfusion::DataFileInfo>>,
            Option<IndexSourceSnapshot>,
        );
        let mut requested: Vec<Request> = Vec::with_capacity(groups.len());
        let mut native_snapshot: Option<lakesoul_metadata::VectorBatchMetadata> = None;
        for group in groups {
            for (prefix, _) in &group.index_prefixes {
                let Some(view) = views.get(prefix).and_then(Option::as_ref) else {
                    self.record_diagnostic(VectorDiagnostic::IndexHeadMissing);
                    return Ok(None);
                };
                let covered = covered_file_names(view);
                let covered_refs: Vec<&str> =
                    covered.iter().map(String::as_str).collect();
                let proof = if let Some(proofs) = &batch_proofs {
                    proofs.get(&view.commit_id).cloned()
                } else if let Some(source) = &source_store {
                    let _proof_timer =
                        self.diagnostic_timer(VectorDiagnostic::ProofLookup);
                    match source.lookup(view.commit_id).await {
                        Ok(proof) => proof,
                        Err(_) => {
                            self.record_diagnostic(VectorDiagnostic::SourceProofMismatch);
                            return Ok(None);
                        }
                    }
                } else {
                    None
                };
                let mut suffix = None;
                let proven = if verified {
                    let Some(head) = heads.get(prefix) else {
                        self.record_diagnostic(VectorDiagnostic::IndexHeadMissing);
                        return Ok(None);
                    };
                    let exact = verified_source_proof_matches(
                        prefix,
                        &group.file_uris,
                        group.shard_identity.as_ref(),
                        &self.vector_search.columns[0].column,
                        self.vector_index_epoch,
                        view.as_ref(),
                        proof.as_ref(),
                        head,
                    ) && proof.as_ref().is_some_and(|proof| {
                        self.query_source
                            .as_ref()
                            .is_some_and(|plan| plan.exact_proof_matches(proof))
                    });
                    if exact {
                        true
                    } else if self.pending_tail_eligible() && tail_context.is_some() {
                        let (Some(proof), Some(identity), Some(plan), Some(client)) = (
                            proof.as_ref(),
                            group.shard_identity.as_ref(),
                            self.query_source.as_ref(),
                            self.source_client.as_ref(),
                        ) else {
                            if self.diagnostics_enabled {
                                self.record_diagnostic(if proof.is_none() {
                                    VectorDiagnostic::SourceProofMissing
                                } else {
                                    VectorDiagnostic::SourceProofMismatch
                                });
                            }
                            return Ok(None);
                        };
                        if !verified_source_base_matches(
                            prefix,
                            Some(identity),
                            &self.vector_search.columns[0].column,
                            self.vector_index_epoch,
                            view.as_ref(),
                            Some(proof),
                            head,
                        ) || !plan.proof_definition_matches(proof)
                        {
                            self.record_diagnostic(VectorDiagnostic::SourceProofMismatch);
                            return Ok(None);
                        }
                        if !plan
                            .partition(&identity.partition_desc)
                            .is_some_and(|part| {
                                head.current_partition_version == Some(part.version)
                            })
                        {
                            self.record_diagnostic(VectorDiagnostic::CurrentPlanMoved);
                            return Ok(None);
                        }
                        if native_snapshot.is_none() {
                            let native_capture_timer =
                                self.diagnostic_timer(VectorDiagnostic::NativeCapture);
                            let captured = match client
                                .0
                                .vector_batch_metadata(&plan.table.table_id)
                                .await
                            {
                                Ok(Some(snapshot)) => snapshot,
                                _ => {
                                    self.record_diagnostic(
                                        VectorDiagnostic::NativeCaptureUnavailable,
                                    );
                                    return Ok(None);
                                }
                            };
                            drop(native_capture_timer);
                            if !plan.current_matches(&captured) {
                                self.record_diagnostic(
                                    VectorDiagnostic::CurrentPlanMoved,
                                );
                                return Ok(None);
                            }
                            native_snapshot = Some(captured);
                        }
                        suffix = crate::vector_pending_tail::pending_files(
                            plan,
                            native_snapshot.as_ref().expect("source captured"),
                            identity,
                            &group.file_uris,
                            proof,
                            &self.primary_keys,
                            crate::vector_pending_tail::TailBudget::default(),
                        );
                        // This existing gate combines lineage, file shape, and budgets.
                        if self.diagnostics_enabled && suffix.is_none() {
                            self.record_diagnostic(
                                VectorDiagnostic::TailAdmissionRejected,
                            );
                        }
                        suffix.is_some()
                    } else {
                        if self.diagnostics_enabled {
                            self.record_diagnostic(if proof.is_none() {
                                VectorDiagnostic::SourceProofMissing
                            } else {
                                VectorDiagnostic::SourceProofMismatch
                            });
                        }
                        false
                    }
                } else if cdc_free {
                    if keys_only {
                        crate::vector_batch::can_skip_candidate_verification(
                            self.cdc_column.as_str(),
                            &group.file_uris,
                            &covered_refs,
                        )
                    } else {
                        crate::vector_batch::can_skip_verification(
                            self.cdc_column.as_str(),
                            view.mutation_head.is_none(),
                            view.mutation_records,
                            &group.file_uris,
                            &covered_refs,
                        )
                    }
                } else {
                    crate::vector_batch::candidate_files_covered(
                        &group.file_uris,
                        &covered_refs,
                    )
                };
                if !proven {
                    if !verified {
                        // Legacy coverage rejection has no separate source proof.
                        self.record_diagnostic(VectorDiagnostic::SourceProofMismatch);
                    }
                    return Ok(None);
                }
                requested.push((
                    prefix.clone(),
                    group.file_uris.clone(),
                    Arc::clone(view),
                    suffix,
                    proof,
                ));
            }
        }
        // Whole-table eager/lazy decision and query memory admission, both
        // from catalog metadata only (no index IO yet).  The estimate uses the
        // user's nprobe unchanged; if it cannot fit the budget the query fails
        // with an actionable error instead of silently degrading or swapping.
        let shard_bytes: Vec<u64> = requested
            .iter()
            .map(|(_, _, view, _, _)| view.segments.iter().map(|s| s.file_size).sum())
            .collect();
        let total_index_bytes: u64 = shard_bytes.iter().sum();
        let prefer_lazy = crate::vector_batch::prefer_lazy_for_total(total_index_bytes);
        let (nprobe_hint, parallelism_hint) = tail_context
            .and_then(|context| {
                context
                    .session_config()
                    .options()
                    .extensions
                    .get::<LakeSoulVectorSearchConfig>()
            })
            .map(|options| (options.nprobe, options.parallelism))
            .unwrap_or((64, 1));
        let (nlist_hint, dim_hint) = requested
            .first()
            .map(|(_, _, view, _, _)| {
                let nlist = view
                    .segments
                    .iter()
                    .map(|segment| segment.cluster_id)
                    .collect::<std::collections::HashSet<_>>()
                    .len();
                let dim = IndexHeader::deserialize(&view.header)
                    .map(|header| header.dim)
                    .unwrap_or(0);
                (nlist, dim)
            })
            .unwrap_or((0, 0));
        let eager = !prefer_lazy.unwrap_or(false);
        let estimate = if nlist_hint == 0 || dim_hint == 0 {
            // Header unavailable: fall back to a whole-index estimate for the
            // eager case and skip the fancy lazy math.
            if eager {
                lakesoul_vector::estimate::eager_memory_bytes(total_index_bytes)
            } else {
                0
            }
        } else {
            crate::vector_budget::VectorQueryBudget::estimate_query_bytes(
                eager,
                requested.len() as u64,
                nprobe_hint,
                nlist_hint,
                dim_hint,
                &shard_bytes,
                parallelism_hint,
            )
        };
        let _admission = crate::vector_budget::budget().admit(estimate).await?;
        let pins = requested
            .iter()
            .map(|(prefix, _, view, _, _)| (prefix.clone(), view.commit_id))
            .collect::<Vec<_>>();
        let pin_timer = self.diagnostic_timer(VectorDiagnostic::Pin);
        let leased = if let Some(snapshot) = &native_snapshot {
            self.catalog
                .acquire_snapshot_read_views(
                    snapshot,
                    &pins,
                    "verified-vector-tail-query",
                )
                .await
        } else {
            // Also mandatory for legacy snapshots: cached handles may only
            // contain metadata and may open segment payloads during probing.
            self.catalog
                .acquire_pinned_read_views(&pins, "vector-query")
                .await
        };
        drop(pin_timer);
        let guard =
            Some(Arc::new(leased.map_err(|error| {
                DataFusionError::External(Box::new(error))
            })?));
        if let Some(snapshot) = &native_snapshot {
            let (Some(plan), Some(client)) = (&self.query_source, &self.source_client)
            else {
                self.record_diagnostic(VectorDiagnostic::NativeRecheckUnavailable);
                return Ok(None);
            };
            let native_recheck_timer =
                self.diagnostic_timer(VectorDiagnostic::NativeRecheck);
            let fresh = match client.0.vector_batch_metadata(&plan.table.table_id).await {
                Ok(Some(snapshot)) => snapshot,
                _ => {
                    self.record_diagnostic(VectorDiagnostic::NativeRecheckUnavailable);
                    return Ok(None);
                }
            };
            drop(native_recheck_timer);
            // Existing lease acquisition guards source versions; UUID/definition
            // and effective ordered file descriptors are explicitly rechecked.
            if !plan.current_matches(&fresh) || fresh.data_files != snapshot.data_files {
                self.record_diagnostic(VectorDiagnostic::CurrentPlanMoved);
                return Ok(None);
            }
        }
        let lookups = requested.iter().map(|(prefix, _, view, _, _)| {
            cached_typed_shard_for_store(store, prefix, view.commit_id, expected_key_kind)
        });
        let cached = futures::future::join_all(lookups).await;
        let mut shards = Vec::with_capacity(requested.len());
        for ((prefix, files, view, suffix, source_proof), cached_shard) in
            requested.into_iter().zip(cached)
        {
            let shard = match cached_shard {
                Some(shard) => {
                    self.record_diagnostic(VectorDiagnostic::PayloadHit);
                    shard
                }
                None => {
                    self.record_diagnostic(VectorDiagnostic::PayloadMiss);
                    let _payload_timer =
                        self.diagnostic_timer(VectorDiagnostic::PayloadLoad);
                    let segments = crate::vector_batch::segment_entries(view.as_ref());
                    let Some(shard) = checked_vector_future(
                        guard.as_ref().expect("snapshot CIDs are pinned"),
                        async {
                            load_typed_shard_with_strategy(
                                store,
                                &prefix,
                                view.commit_id,
                                view.version,
                                &view.header,
                                &segments,
                                view.mutation_head.as_deref(),
                                view.mutation_records,
                                expected_key_kind,
                                prefer_lazy,
                            )
                            .await
                            .map_err(|error| {
                                DataFusionError::External(error.into_boxed_error())
                            })
                        },
                    )
                    .await?
                    else {
                        self.record_diagnostic(VectorDiagnostic::PayloadUnsupported);
                        return Ok(None);
                    };
                    shard
                }
            };
            let pending_tail = if let Some(suffix) = suffix {
                let (Some(plan), Some(context), Some(lease), Some(proof)) =
                    (&self.query_source, tail_context, &guard, &source_proof)
                else {
                    self.record_diagnostic(VectorDiagnostic::TailAdmissionRejected);
                    return Ok(None);
                };
                let Some(part) = plan.partition(&proof.partition_desc) else {
                    self.record_diagnostic(VectorDiagnostic::CurrentPlanMoved);
                    return Ok(None);
                };
                let target = match files
                    .iter()
                    .map(|path| canonical_source_path(path))
                    .collect::<lakesoul_metadata::Result<Vec<_>>>()
                {
                    Ok(files) => files,
                    Err(_) => {
                        self.record_diagnostic(VectorDiagnostic::TailAdmissionRejected);
                        return Ok(None);
                    }
                };
                let full_schema = self
                    .verified_fallback_schema
                    .as_ref()
                    .unwrap_or(&self.file_schema);
                let tail_timer = self.diagnostic_timer(VectorDiagnostic::TailRead);
                let reading = crate::vector_pending_tail::PendingTail::read(
                    &suffix,
                    part.version,
                    target,
                    &self.vector_search.columns[0].column,
                    shard.dim(),
                    full_schema,
                    &self.primary_keys,
                    &self.object_store_options,
                    &plan.table.table_path,
                    Arc::clone(context),
                    lease,
                    crate::vector_pending_tail::TailBudget::default(),
                );
                let read =
                    tokio::time::timeout(std::time::Duration::from_secs(2), reading)
                        .await;
                drop(tail_timer);
                match read {
                    Ok(Ok(tail)) => Some(Arc::new(tail)),
                    failure => {
                        if self.diagnostics_enabled {
                            self.record_diagnostic(if failure.is_err() {
                                VectorDiagnostic::TailReadTimeout
                            } else {
                                VectorDiagnostic::TailWorkFailed
                            });
                        }
                        datafusion::physical_plan::metrics::MetricBuilder::new(
                            &self.metrics,
                        )
                        .counter("pending_tail_rejected", 0)
                        .add(1);
                        return Ok(None);
                    }
                }
            } else {
                None
            };
            let covered = covered_file_names(view.as_ref());
            shards.push(CachedSnapshotShard {
                prefix,
                files,
                covered,
                view,
                shard,
                source_proof,
                pending_tail,
                prepared_exclusions: None,
            });
        }
        if guard
            .as_ref()
            .is_some_and(|guard| guard.ensure_valid().is_err())
        {
            self.record_diagnostic(VectorDiagnostic::PinUnusable);
            return Ok(None);
        }
        let mut bytes = shards.iter().fold(cache_key.len(), |bytes, slot| {
            bytes
                .saturating_add(slot.shard.memory_bytes())
                .saturating_add(
                    slot.pending_tail
                        .as_ref()
                        .map_or(0, |tail| tail.memory_bytes),
                )
        });
        if shards.iter().any(|slot| slot.pending_tail.is_some())
            && snapshot_cache_enabled()
            && prepared_exclusions_enabled()
        {
            let budget = snapshot_cache_bytes();
            for slot in &mut shards {
                let Some(tail) = &slot.pending_tail else {
                    continue;
                };
                // The tail's frozen set contains all MOR keys, including NULL
                // or far-away replacements that never enter exact tail top-k.
                if let Some(plan) = slot.shard.prepare_exclusions(
                    Arc::clone(&tail.excluded),
                    budget.saturating_sub(bytes),
                ) {
                    bytes += plan.reserved_bytes();
                    slot.prepared_exclusions = Some(Arc::new(plan));
                }
            }
        }
        let entry = Arc::new(CachedSnapshot {
            key: cache_key,
            _store: Arc::clone(store),
            shards,
            verified_read_guard: guard,
            bytes,
        });
        snapshot_cache_put(Arc::clone(&entry));
        Ok(Some((entry, resolve_ms, false)))
    }

    /// True when the exact re-rank can run directly on the index and the
    /// on-demand decoded-block cache, without the per-bucket readers.
    ///
    /// The scan must be a single-column exact search with no filter between
    /// the scan and the sort, the projection must be primary keys plus the
    /// searched column, every bucket must be one data file and the payload
    /// cache must be on.  The snapshot coverage proof still runs per query, so
    /// an unproven commit falls back to the reader path.
    fn exact_fast_path_eligible(
        &self,
        session_config: &datafusion::execution::config::SessionConfig,
    ) -> bool {
        // Escape hatch for A/B runs against the reader path.
        if std::env::var("LAKESOUL_VECTOR_EXACT_DIRECT").is_ok_and(|value| value == "0") {
            return false;
        }
        if !lakesoul_io::pk_locator::vector_exact_block_cache_enabled() {
            return false;
        }
        if self.vector_search.order_by
            || !self.vector_search.is_single()
            || !self.vector_search.narrow
            || !self.partition_cols.is_empty()
            || !self.exact_ranking_matches_sort()
            || self.keep_rows() == 0
            || (std::env::var("LAKESOUL_VECTOR_MULTI_FILE_EXACT")
                .is_ok_and(|value| value == "0")
                && self.file_groups.iter().any(|group| group.len() != 1))
        {
            return false;
        }
        let column = self.vector_search.columns[0].column.as_str();
        let Ok(vector_field) = self.file_schema.field_with_name(column) else {
            return false;
        };
        // The single-precision scorer covers stored 32-bit float lists.
        let stored_f32 = match vector_field.data_type() {
            DataType::FixedSizeList(field, _) | DataType::List(field) => {
                field.data_type() == &DataType::Float32
            }
            _ => false,
        };
        if !stored_f32 || self.file_schema.field_with_name(column).is_err() {
            return false;
        }
        // The direct read produces the ranking columns (primary keys and the
        // searched vector column) in exact-distance order.  A projection with
        // more columns keeps the fast path: those columns are fetched in the
        // deferred payload pass over the kept rows, which needs a known limit
        // and `narrow` (both already required above).
        let ranking = self.ranking_columns();
        let has_extra_projection = self
            .schema
            .fields()
            .iter()
            .any(|field| !ranking.contains(field.name()));
        !has_extra_projection || self.defers_payload(session_config)
    }

    /// Serve an exact re-rank from the index keys and the decoded-block cache.
    ///
    /// Returns `None` whenever a condition cannot be proven; the caller then
    /// runs the per-bucket reader path.
    fn try_exact_batches(
        &self,
        context: &TaskContext,
        nprobe: usize,
        parallelism: usize,
    ) -> DFResult<Option<Vec<arrow::record_batch::RecordBatch>>> {
        if !self.exact_fast_path_eligible(context.session_config()) {
            return Ok(None);
        }
        let store = context
            .runtime_env()
            .object_store(self.object_store_url.clone())
            .map_err(|error| {
                DataFusionError::External(
                    rootcause::report!("failed to get object store: {}", error)
                        .into_boxed_error(),
                )
            })?;
        let t_handoff = std::time::Instant::now();
        let mut handoff_ms = 0.0_f64;
        let batches = tokio::task::block_in_place(|| {
            handoff_ms = t_handoff.elapsed().as_secs_f64() * 1000.0;
            lakesoul_io::session::GLOBAL_RUNTIME.block_on(self.exact_batches_inner(
                &store,
                nprobe,
                parallelism,
            ))
        });
        if std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok() {
            debug!(
                handoff_ms,
                total_ms = t_handoff.elapsed().as_secs_f64() * 1000.0,
                "vector exact direct profile"
            );
        }
        batches
    }

    /// True when the filtered fast path can run: the plan has a filter, the
    /// search is a single-column exact re-rank and the scan's rows can be
    /// re-read by primary key (no CDC tombstones, no partition columns whose
    /// values the predicate might reference).
    fn filtered_fast_path_eligible(&self) -> bool {
        if std::env::var("LAKESOUL_VECTOR_FILTER_EXACT").is_ok_and(|value| value == "0") {
            return false;
        }
        let Some(column) = self.vector_search.columns.first() else {
            return false;
        };
        let stored_f32 = self
            .file_schema
            .field_with_name(&column.column)
            .map(|field| is_float_list(field.data_type()))
            .unwrap_or(false);
        (self.filter.is_some()
            || self.cdc_filter.is_some()
            || !self.partition_cols.is_empty())
            && self.vector_search.is_single()
            && !self.vector_search.order_by
            && self.exact_ranking_matches_sort()
            && self.keep_rows() > 0
            && stored_f32
    }

    /// Serve a filtered exact query from the index candidates.
    ///
    /// Returns `None` whenever the candidates cannot be re-read (no coverage
    /// proof) or the predicate cannot be evaluated here; the caller then runs
    /// the regular reader path.
    fn try_filtered_batches(
        &self,
        context: &Arc<TaskContext>,
        nprobe: usize,
        parallelism: usize,
    ) -> DFResult<Option<Vec<arrow::record_batch::RecordBatch>>> {
        if !self.filtered_fast_path_eligible() {
            return Ok(None);
        }
        let store = context
            .runtime_env()
            .object_store(self.object_store_url.clone())
            .map_err(|error| {
                DataFusionError::External(
                    rootcause::report!("failed to get object store: {}", error)
                        .into_boxed_error(),
                )
            })?;
        tokio::task::block_in_place(|| {
            lakesoul_io::session::GLOBAL_RUNTIME.block_on(self.filtered_batches_inner(
                &store,
                context,
                nprobe,
                parallelism,
            ))
        })
    }

    /// Async body of [`Self::try_filtered_batches`].
    ///
    /// The plan asks for `limit` rows but the filter sits above the scan, so
    /// the candidate set has to yield at least `keep_rows` *matching* rows.
    /// Probe the candidates, read their rows through the reader, evaluate the
    /// predicate here and widen the probe (×4 candidates per round) until
    /// enough rows match or the env-configured cap is reached.
    async fn filtered_batches_inner(
        &self,
        store: &Arc<dyn object_store::ObjectStore>,
        context: &Arc<TaskContext>,
        nprobe: usize,
        parallelism: usize,
    ) -> DFResult<Option<Vec<arrow::record_batch::RecordBatch>>> {
        // Every row read back must satisfy the plan's filter (if any) and, on
        // a CDC table, must not be a delete tombstone.
        let mut predicates: Vec<&Arc<dyn PhysicalExpr>> = Vec::new();
        if let Some(filter) = self.filter.as_ref() {
            predicates.push(filter);
        }
        if let Some(cdc_filter) = self.cdc_filter.as_ref() {
            predicates.push(cdc_filter);
        }
        #[cfg(test)]
        FILTERED_CANDIDATE_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_inner = std::time::Instant::now();
        let column = &self.vector_search.columns[0];
        let metric = column.metric.clone();
        let layout =
            KeyLayout::from_schema(self.file_schema.as_ref(), &self.primary_keys)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let codec = KeyCodec::new(layout.clone())
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let expected_key_kind = layout.kind_hash();
        let query =
            lakesoul_io::vector::search::parse_query_vector(&column.query_csv, None)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let groups = self
            .file_groups
            .iter()
            .enumerate()
            .map(|(index, group)| self.group_files(index, group))
            .collect::<DFResult<Vec<_>>>()?;
        let (snapshot, _, _) = match self
            .expected_snapshot(
                store,
                &groups,
                expected_key_kind,
                false,
                None,
                false,
                false,
            )
            .await?
        {
            Some(resolved) => resolved,
            None => return Ok(None),
        };
        let shards: Vec<LoadedShard> = snapshot
            .shards
            .iter()
            .map(|slot| slot.shard.clone())
            .collect();
        let target = self.keep_rows().max(1);
        let mut overfetch = std::env::var("LAKESOUL_VECTOR_FILTER_OVERFETCH")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(4)
            .max(1);
        let max_overfetch = std::env::var("LAKESOUL_VECTOR_FILTER_MAX_OVERFETCH")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(64)
            .max(overfetch);
        let span = tracing::Span::current();
        loop {
            let candidates_per_bucket = self.vector_search.top_k.max(1) * overfetch;
            let per_shard = {
                let _probe_timer = self.diagnostic_timer(VectorDiagnostic::Probe);
                probe_shards(
                    &shards,
                    &query,
                    candidates_per_bucket,
                    nprobe,
                    parallelism,
                    snapshot.verified_read_guard.clone(),
                )
                .await?
            };
            let descending = !metric.eq_ignore_ascii_case("L2");
            let mut best: std::collections::HashMap<IndexKey, f32> =
                std::collections::HashMap::new();
            for hits in per_shard.into_iter().flatten() {
                best.entry(hits.key)
                    .and_modify(|score| {
                        *score = if descending {
                            score.max(hits.score)
                        } else {
                            score.min(hits.score)
                        }
                    })
                    .or_insert(hits.score);
            }
            if best.is_empty() {
                return Ok(Some(Vec::new()));
            }
            let mut keys: Vec<IndexKey> = best.into_keys().collect();
            keys.sort();
            let decoded = codec
                .decode(&keys)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
            // The predicate is evaluated on rows read from the files, so the
            // filters are the candidates' primary keys.
            let mut pk_fields = Vec::with_capacity(self.primary_keys.len());
            let mut pk_columns = Vec::with_capacity(self.primary_keys.len());
            for key in &self.primary_keys {
                let position = self
                    .primary_keys
                    .iter()
                    .position(|candidate| candidate == key)
                    .unwrap_or(0);
                let field = self.file_schema.field_with_name(key)?;
                pk_fields.push(field.clone());
                pk_columns.push(Arc::clone(&decoded[position]));
            }
            let pk_batch = arrow::record_batch::RecordBatch::try_new(
                Arc::new(Schema::new(pk_fields)),
                pk_columns,
            )?;
            let filters = self.pk_filters(&pk_batch)?;
            let configs = self.build_configs_with(
                &self.candidate_schema,
                filters,
                nprobe,
                parallelism,
                false,
            )?;
            let guard = snapshot
                .verified_read_guard
                .as_ref()
                .expect("snapshot CIDs are pinned");
            guard
                .ensure_valid()
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let rows = Self::read_configs(configs, context, &span, profile)?;
            guard
                .ensure_valid()
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            let mut passing: Vec<arrow::record_batch::RecordBatch> = Vec::new();
            let mut passing_rows = 0usize;
            for batch in rows {
                if batch.num_rows() == 0 {
                    continue;
                }
                let mut kept = batch;
                for predicate_expr in &predicates {
                    if kept.num_rows() == 0 {
                        break;
                    }
                    let predicate = match predicate_expr.evaluate(&kept) {
                        Ok(value) => value.into_array(kept.num_rows())?,
                        // A predicate the scan cannot evaluate here (e.g. one
                        // referencing a partition column): use the reader path.
                        Err(_) => return Ok(None),
                    };
                    let Some(predicate) = predicate
                        .as_any()
                        .downcast_ref::<arrow::array::BooleanArray>()
                    else {
                        return Ok(None);
                    };
                    kept = arrow::compute::filter_record_batch(&kept, predicate)?;
                }
                passing_rows += kept.num_rows();
                if kept.num_rows() > 0 {
                    passing.push(kept);
                }
            }
            let exhausted = overfetch >= max_overfetch;
            if passing_rows >= target || exhausted {
                let ranked = if passing.is_empty() {
                    Vec::new()
                } else {
                    rank_by_exact_distance(&self.vector_search, &metric, passing)?
                };
                let kept = if ranked.is_empty() {
                    Vec::new()
                } else {
                    vec![take_first_rows(&ranked, target)?]
                };
                if profile {
                    debug!(
                        overfetch,
                        candidates = keys.len(),
                        passing_rows,
                        kept_rows =
                            kept.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                        total_ms = t_inner.elapsed().as_secs_f64() * 1000.0,
                        "vector filtered exact profile"
                    );
                }
                guard
                    .ensure_valid()
                    .map_err(|error| DataFusionError::External(Box::new(error)))?;
                return kept
                    .iter()
                    .map(|batch| project_batch(batch, &self.schema))
                    .collect::<DFResult<Vec<_>>>()
                    .map(Some);
            }
            overfetch = overfetch.saturating_mul(4).min(max_overfetch);
        }
    }

    /// Probe the shards directly, load the candidates' stored vectors from the
    /// decoded-block cache, rank them with the exact distance and return the rows the
    /// plan's limit may return.
    async fn exact_batches_inner(
        &self,
        store: &Arc<dyn object_store::ObjectStore>,
        nprobe: usize,
        parallelism: usize,
    ) -> DFResult<Option<Vec<arrow::record_batch::RecordBatch>>> {
        #[cfg(test)]
        EXACT_DIRECT_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_inner = std::time::Instant::now();
        let column = &self.vector_search.columns[0];
        let t_layout = std::time::Instant::now();
        let layout =
            KeyLayout::from_schema(self.file_schema.as_ref(), &self.primary_keys)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let expected_key_kind = layout.kind_hash();
        let codec = KeyCodec::new(layout)
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let codec_ms = t_layout.elapsed().as_secs_f64() * 1000.0;
        let t_query = std::time::Instant::now();
        let query =
            lakesoul_io::vector::search::parse_query_vector(&column.query_csv, None)
                .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        let query_ms = t_query.elapsed().as_secs_f64() * 1000.0;
        let top_k = self.vector_search.candidates_per_bucket();
        let t_groups = std::time::Instant::now();
        let groups = self
            .file_groups
            .iter()
            .enumerate()
            .map(|(index, group)| self.group_files(index, group))
            .collect::<DFResult<Vec<_>>>()?;
        let groups_ms = t_groups.elapsed().as_secs_f64() * 1000.0;
        let (snapshot, resolve_ms, snapshot_cached) = match self
            .expected_snapshot(
                store,
                &groups,
                expected_key_kind,
                true,
                None,
                false,
                false,
            )
            .await?
        {
            Some(resolved) => resolved,
            None => return Ok(None),
        };
        let shards: Vec<LoadedShard> = snapshot
            .shards
            .iter()
            .map(|slot| slot.shard.clone())
            .collect();
        if shards.len() != groups.len() {
            return Ok(None);
        }
        let Ok(vector_field) = self.file_schema.field_with_name(&column.column) else {
            return Ok(None);
        };
        let vector_field: arrow::datatypes::FieldRef = Arc::new(vector_field.clone());
        let key_types = self
            .primary_keys
            .iter()
            .map(|key| {
                self.file_schema
                    .field_with_name(key)
                    .map(|field| field.data_type().clone())
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "primary key is missing from the file schema: {error}"
                ))
            })?;
        let ascending = column.metric.eq_ignore_ascii_case("L2");
        let t_fetch = std::time::Instant::now();
        let profile_fetch = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        // Open every bucket's payload first (page cache and key index are
        // already warm after the first query); `open` is async and the buckets
        // are independent files.
        // File age per bucket: the catalog revision of the newest index
        // segment that covers the file.  The resolver reads a candidate key
        // from the newest file that holds it, which is the row the
        // merge-on-read view shows for a key written more than once.
        let mut file_age: std::collections::HashMap<String, u64> =
            std::collections::HashMap::new();
        for slot in &snapshot.shards {
            for segment in &slot.view.segments {
                for file in &segment.data_files {
                    let name = file.rsplit('/').next().unwrap_or(file.as_str());
                    let age = file_age.entry(name.to_string()).or_insert(0);
                    *age = (*age).max(segment.birth_version);
                }
            }
        }
        let bucket_ranks: Vec<Vec<u64>> = self
            .file_groups
            .iter()
            .map(|files| {
                files
                    .iter()
                    .map(|file| {
                        let name = file
                            .object_meta
                            .location
                            .as_ref()
                            .rsplit('/')
                            .next()
                            .unwrap_or_default();
                        file_age.get(name).copied().unwrap_or(0)
                    })
                    .collect()
            })
            .collect();
        let opens =
            self.file_groups
                .iter()
                .zip(bucket_ranks.iter())
                .map(|(files, ranks)| {
                    let store = Arc::clone(store);
                    // Oldest file first, so the payload reads follow the write
                    // order and a key present in several files picks the newest.
                    let mut order: Vec<usize> = (0..files.len()).collect();
                    order.sort_by_key(|position| (ranks[*position], *position));
                    let locations: Vec<object_store::path::Path> = order
                        .iter()
                        .map(|position| files[*position].object_meta.location.clone())
                        .collect();
                    let ordered_ranks: Vec<u64> =
                        order.iter().map(|position| ranks[*position]).collect();
                    let key_types = key_types.clone();
                    let key_columns = self.primary_keys.clone();
                    let field = Arc::clone(&vector_field);
                    async move {
                        // One source per data file: a bucket may hold several
                        // append-only files, and the resolver below picks the file
                        // that owns each candidate key.
                        let mut sources = Vec::with_capacity(locations.len());
                        for location in locations {
                            let format =
                                PhysicalFormat::from_extension(location.as_ref()).ok()?;
                            sources.push(
                                lakesoul_io::pk_locator::VectorBlockSource::open_cached(
                                    Arc::clone(&store),
                                    &location,
                                    format,
                                    &key_columns,
                                    &key_types,
                                    &field,
                                )
                                .await?,
                            );
                        }
                        Some((sources, ordered_ranks))
                    }
                });
        let lease = snapshot
            .verified_read_guard
            .as_ref()
            .expect("snapshot CIDs are pinned");
        let sources = checked_vector_future(lease, async {
            Ok(futures::future::join_all(opens).await)
        })
        .await?;
        let query = Arc::new(query);
        // One thread per bucket: probe the bucket's shard and read that
        // bucket's candidate vectors in the same thread.  Fusing the two
        // phases lets a bucket start its preads as soon as its own probe is
        // done instead of waiting for the slowest shard.
        let probe_timer = self.diagnostic_timer(VectorDiagnostic::Probe);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut tasks = Vec::with_capacity(shards.len());
        for (bucket, shard) in shards.iter().enumerate() {
            let shard = shard.clone();
            let query = Arc::clone(&query);
            let source = sources.get(bucket).cloned().flatten();
            let lease = Arc::clone(lease);
            let cancel = Arc::clone(&stop);
            tasks.push(lakesoul_io::session::GLOBAL_RUNTIME.spawn_blocking(
                move || -> DFResult<Option<(arrow::array::ArrayRef, Vec<IndexKey>)>> {
                    lease
                        .ensure_valid()
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    let Some((sources, ranks)) = source else {
                        return Ok(None);
                    };
                    let query_ref: [&[f32]; 1] = [query.as_slice()];
                    let probed = shard
                        .search_batch_controlled(
                            &query_ref,
                            top_k,
                            nprobe,
                            parallelism,
                            cancel,
                        )
                        .map_err(|error| {
                            DataFusionError::External(error.into_boxed_error())
                        })?;
                    let hits = probed.into_iter().next().unwrap_or_default();
                    // Dedupe the shard's hits by key (keeping the best
                    // approximate score) and keep the bucket's top-k.
                    let mut best: std::collections::HashMap<IndexKey, f32> =
                        std::collections::HashMap::with_capacity(hits.len());
                    for hit in hits {
                        // L2 distance: smaller is better; IP dot product:
                        // larger is better.
                        best.entry(hit.key)
                            .and_modify(|score| {
                                *score = if ascending {
                                    score.min(hit.score)
                                } else {
                                    score.max(hit.score)
                                }
                            })
                            .or_insert(hit.score);
                    }
                    let mut ranked: Vec<(f32, IndexKey)> =
                        best.into_iter().map(|(key, score)| (score, key)).collect();
                    ranked.sort_by(|left, right| {
                        let order = left
                            .0
                            .partial_cmp(&right.0)
                            .unwrap_or(std::cmp::Ordering::Equal);
                        // Keep the best `top_k` by the index score: the
                        // nearest distances (L2) or the largest dot
                        // products (IP).
                        if ascending { order } else { order.reverse() }
                    });
                    ranked.truncate(top_k);
                    let keys: Vec<IndexKey> =
                        ranked.into_iter().map(|(_, key)| key).collect();
                    // Resolve every candidate key across this bucket's
                    // files: a key unique to one file is read from it, and
                    // a key written more than once is read from the newest
                    // version's file (a tie, i.e. an unknown age order,
                    // falls back to the merge-on-read reader path).
                    let Some(array) = lakesoul_io::pk_locator::take_multi_file_ranked(
                        &sources, &ranks, &keys,
                    ) else {
                        return Ok(None);
                    };
                    lease
                        .ensure_valid()
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    Ok(Some((array, keys)))
                },
            ));
        }
        // Drain even if one bucket fails/deopts or the exact pin is lost.
        let fetched = drain_vector_tasks(tasks, Some(lease), &stop).await?;
        drop(probe_timer);
        let Some(fetched) = fetched.into_iter().collect::<Option<Vec<_>>>() else {
            self.record_diagnostic(VectorDiagnostic::PayloadUnsupported);
            return Ok(None);
        };
        let mut keys: Vec<IndexKey> = Vec::new();
        let mut bucket_arrays: Vec<arrow::array::ArrayRef> = Vec::new();
        let mut bucket_of_row: Vec<u32> = Vec::new();
        let mut scores: Vec<f64> = Vec::new();
        for (array, bucket_keys) in fetched {
            if array.len() != bucket_keys.len() {
                return Ok(None);
            }
            let base = keys.len();
            scores.resize(base + bucket_keys.len(), 0.0);
            accumulate_exact_scores(
                &array,
                query.as_slice(),
                ascending,
                &mut scores[base..],
            )?;
            bucket_of_row.extend(std::iter::repeat_n(
                bucket_arrays.len() as u32,
                bucket_keys.len(),
            ));
            keys.extend(bucket_keys);
            bucket_arrays.push(array);
        }
        let fetch_ms = t_fetch.elapsed().as_secs_f64() * 1000.0;
        if profile_fetch {
            println!(
                "vector exact fused probe+read profile fused_ms={fetch_ms:.3} \
                 candidates={} buckets={}",
                keys.len(),
                bucket_arrays.len()
            );
        }
        if keys.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let keep = self.keep_rows().min(keys.len());
        let t_rank = std::time::Instant::now();
        let mut order: Vec<u32> = (0..keys.len() as u32).collect();
        if keep < order.len() {
            order.select_nth_unstable_by(keep - 1, |left, right| {
                scores[*left as usize].total_cmp(&scores[*right as usize])
            });
            order.truncate(keep);
        }
        // The rows leave this scan ordered by their exact distance: the
        // `exact` statement's Sort above the scan only re-establishes that
        // order, so the fast physical plan drops the Sort and the distance
        // expression is never evaluated a second time.
        order.sort_unstable_by(|left, right| {
            scores[*left as usize].total_cmp(&scores[*right as usize])
        });
        // Gather the kept rows bucket by bucket: one `take` per bucket instead
        // of one per candidate.  The sort above decides the final order, so
        // returning them grouped by bucket is fine.
        let mut offsets = Vec::with_capacity(bucket_arrays.len());
        let mut start = 0usize;
        for array in &bucket_arrays {
            offsets.push(start);
            start += array.len();
        }
        let mut per_bucket_rows: Vec<Vec<u32>> = vec![Vec::new(); bucket_arrays.len()];
        for position in &order {
            let position = *position as usize;
            let bucket = bucket_of_row[position] as usize;
            per_bucket_rows[bucket].push((position - offsets[bucket]) as u32);
        }
        let mut kept_keys: Vec<IndexKey> = Vec::with_capacity(keep);
        let mut taken_vectors: Vec<arrow::array::ArrayRef> = Vec::new();
        // Buckets whose kept rows are empty contribute no array: keep the
        // mapping from a bucket to its index in `taken_vectors` instead of
        // assuming they line up (a bucket with no row in the final top-k would
        // otherwise shift every later bucket's array).
        let mut array_of_bucket = vec![usize::MAX; bucket_arrays.len()];
        for (bucket, rows) in per_bucket_rows.iter().enumerate() {
            if rows.is_empty() {
                continue;
            }
            let indices = arrow::array::UInt32Array::from(rows.clone());
            let taken = arrow::compute::take(&bucket_arrays[bucket], &indices, None)
                .map_err(|error| {
                    DataFusionError::Execution(format!(
                        "failed to gather the kept candidate vectors: {error}"
                    ))
                })?;
            if taken.len() != rows.len() {
                return Ok(None);
            }
            array_of_bucket[bucket] = taken_vectors.len();
            taken_vectors.push(taken);
        }
        // `order` is sorted by distance; `taken_vectors[array_of_bucket]`
        // follows the per-bucket rows, so put the kept rows back into that
        // order.
        let mut per_bucket_cursor = vec![0usize; bucket_arrays.len()];
        let mut gathered: Vec<(usize, usize)> = Vec::with_capacity(order.len());
        for position in &order {
            let position = *position as usize;
            kept_keys.push(keys[position].clone());
            let bucket = bucket_of_row[position] as usize;
            let array = array_of_bucket[bucket];
            if array == usize::MAX {
                return Ok(None);
            }
            let local = per_bucket_cursor[bucket];
            if local >= taken_vectors[array].len() {
                return Ok(None);
            }
            per_bucket_cursor[bucket] += 1;
            gathered.push((array, local));
        }
        let vector_column = if taken_vectors.len() == 1 {
            taken_vectors.pop().expect("one bucket")
        } else {
            let refs: Vec<&dyn arrow::array::Array> =
                taken_vectors.iter().map(|array| array.as_ref()).collect();
            arrow::compute::interleave(&refs, &gathered).map_err(|error| {
                DataFusionError::Execution(format!(
                    "failed to merge the kept candidate vectors: {error}"
                ))
            })?
        };
        let decoded = codec
            .decode(&kept_keys)
            .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
        // Emit the ranking columns only; a projection with extra columns is
        // completed by the deferred payload pass in `execute`.
        let output_schema = self.ranking_schema();
        let mut columns: Vec<arrow::array::ArrayRef> =
            Vec::with_capacity(output_schema.fields().len());
        for field in output_schema.fields() {
            if let Some(position) =
                self.primary_keys.iter().position(|key| key == field.name())
            {
                let array = &decoded[position];
                if array.data_type() != field.data_type() {
                    return Ok(None);
                }
                columns.push(Arc::clone(array));
            } else if field.name() == &column.column {
                if vector_column.data_type() != field.data_type() {
                    return Ok(None);
                }
                columns.push(Arc::clone(&vector_column));
            } else {
                return Ok(None);
            }
        }
        let rank_ms = t_rank.elapsed().as_secs_f64() * 1000.0;
        if profile {
            debug!(
                resolve_ms,
                snapshot_cached,
                fetch_ms,
                rank_ms,
                codec_ms,
                query_ms,
                groups_ms,
                candidates = keys.len(),
                kept = kept_keys.len(),
                buckets = bucket_arrays.len(),
                total_ms = t_inner.elapsed().as_secs_f64() * 1000.0,
                "vector exact direct inner profile"
            );
        }
        snapshot
            .verified_read_guard
            .as_ref()
            .expect("snapshot CIDs are pinned")
            .ensure_valid()
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        Ok(Some(vec![arrow::record_batch::RecordBatch::try_new(
            output_schema,
            columns,
        )?]))
    }

    /// Read every bucket's candidates through the native reader.
    ///
    /// The reader's async API is not `Send`, so it is driven through the
    /// blocking wrapper on the global runtime; the candidate set is bounded by
    /// top_k × bucket_count and cheap to collect.  Buckets are independent —
    /// their indexes and data files do not overlap — so they are read in
    /// parallel, one scoped thread per bucket. Every reader borrows the caller's
    /// runtime and stores, so immutable locator entries keep the same namespace
    /// across buckets and queries in that runtime.
    fn read_configs(
        configs: Vec<LakeSoulIOConfig>,
        context: &Arc<TaskContext>,
        span: &tracing::Span,
        profile: bool,
    ) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
        fn read_bucket(
            config: LakeSoulIOConfig,
            context: Arc<TaskContext>,
            profile: bool,
        ) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
            let t_create = std::time::Instant::now();
            // `new_with_io_session` does not enforce `LakeSoulReader::new`'s
            // nonempty-file invariant. Keep that rejection before adapting.
            if config.files_slice().is_empty() {
                return Err(DataFusionError::External(
                    rootcause::report!("LakeSoulReader has the wrong number of files")
                        .into_boxed_error(),
                ));
            }
            // Keep the original context: rebuilding one from its runtime would
            // lose the consumer's function registries and session options.
            let session =
                LakeSoulIOSession::from_plain_config_and_context(config, context);
            let reader = LakeSoulReader::new_with_io_session(session)
                .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
            let mut sync_reader =
                SyncSendableMutableLakeSoulReader::new_with_global_runtime(reader);
            let create = t_create.elapsed();
            let t_start = std::time::Instant::now();
            sync_reader
                .start_blocked()
                .map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
            let start = t_start.elapsed();
            let t_scan = std::time::Instant::now();
            let mut rows = 0usize;
            let mut batches = Vec::new();
            while let Some(batch) = sync_reader.next_rb_blocked() {
                let batch =
                    batch.map_err(|e| DataFusionError::External(e.into_boxed_error()))?;
                rows += batch.num_rows();
                batches.push(batch);
            }
            if profile {
                debug!(
                    create_ms = create.as_secs_f64() * 1000.0,
                    start_ms = start.as_secs_f64() * 1000.0,
                    scan_ms = t_scan.elapsed().as_secs_f64() * 1000.0,
                    rows,
                    "profiled vector search bucket"
                );
            }
            Ok(batches)
        }

        let t_handoff = std::time::Instant::now();
        let mut handoff_ms = 0.0_f64;
        let t_total = std::time::Instant::now();
        // A bucket maps to one hash-bucket shard.  One OS thread per bucket
        // keeps cold shards independent, but it also means every bucket's index
        // is materialized concurrently (and each bucket reader brings its own
        // decoded blocks).  On a memory-constrained host a 16-bucket table then
        // needs `16 x shard_bytes` of RSS and the query is OOM-killed instead of
        // failing; run the buckets in bounded waves.  The shard loader has its
        // own bound (`LAKESOUL_VECTOR_INDEX_LOAD_CONCURRENCY`); this one caps
        // the per-query reader/thread fan-out as well.
        let bucket_threads = std::env::var("LAKESOUL_VECTOR_SEARCH_BUCKET_THREADS")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(4);
        let batches = tokio::task::block_in_place(|| {
            handoff_ms = t_handoff.elapsed().as_secs_f64() * 1000.0;
            let mut configs = configs;
            if configs.len() == 1 {
                let config = configs.pop().expect("one config");
                return read_bucket(config, Arc::clone(context), profile);
            }
            let mut batches: Vec<arrow::record_batch::RecordBatch> = Vec::new();
            for wave in configs.chunks(bucket_threads.max(1)) {
                let mut wave_batches = std::thread::scope(|scope| {
                    let handles: Vec<_> = wave
                        .iter()
                        .map(|config| {
                            let span = span.clone();
                            let context = Arc::clone(context);
                            scope.spawn(move || {
                                let _entered = span.enter();
                                read_bucket(config.clone(), context, profile)
                            })
                        })
                        .collect();
                    let mut wave_batches: Vec<arrow::record_batch::RecordBatch> =
                        Vec::new();
                    for handle in handles {
                        let mut bucket_batches = handle.join().map_err(|_| {
                            DataFusionError::Execution(
                                "vector search bucket reader panicked".to_string(),
                            )
                        })??;
                        wave_batches.append(&mut bucket_batches);
                    }
                    Ok::<_, DataFusionError>(wave_batches)
                })?;
                batches.append(&mut wave_batches);
            }
            Ok::<_, DataFusionError>(batches)
        });
        if profile {
            debug!(
                handoff_ms,
                total_ms = t_total.elapsed().as_secs_f64() * 1000.0,
                "vector read_configs profile"
            );
        }
        batches
    }

    /// Rank the phase-1 candidates, keep the rows the plan's limit may return
    /// and read their payload columns in a second pass over the same files.
    #[allow(clippy::too_many_arguments)]
    fn deferred_payload_batches(
        &self,
        context: &Arc<TaskContext>,
        candidates: Vec<arrow::record_batch::RecordBatch>,
        nprobe: usize,
        parallelism: usize,
        metric: &str,
        span: &tracing::Span,
        profile: bool,
        partition: usize,
    ) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
        if candidates.is_empty() {
            return Ok(candidates);
        }
        let ranked = if self.vector_search.order_by && self.vector_search.is_single() {
            let ranked_schema = candidates[0].schema();
            order_by_index_distance(candidates, &ranked_schema)?
        } else {
            rank_by_exact_distance(&self.vector_search, metric, candidates)?
        };
        if ranked.is_empty() {
            return Ok(Vec::new());
        }
        let kept = take_first_rows(&ranked, self.keep_rows())?;
        if kept.num_rows() == 0 {
            return Ok(Vec::new());
        }

        let counters = VectorSearchCounters::new(&self.metrics, partition);
        counters.ranked.add(kept.num_rows());
        let filters = self.pk_filters(&kept)?;
        let configs =
            self.build_configs(&self.reader_schema(), filters, nprobe, parallelism)?;
        let payload = Self::read_configs(configs, context, span, profile)?;
        let payload_rows: usize = payload.iter().map(|batch| batch.num_rows()).sum();
        counters.payload_rows.add(payload_rows);
        let ordered = order_payload_by_keys(&kept, payload, &self.primary_keys)?;
        ordered
            .iter()
            .map(|batch| project_batch(batch, &self.schema))
            .collect()
    }

    /// Read the projected payload columns of the rows a direct exact read kept.
    ///
    /// The direct path ranks in the process and returns the ranking columns
    /// (primary keys plus the searched vector column); a projection that asks
    /// for anything else fetches those columns in a second pass over the same
    /// files, filtered to the kept primary keys.  That keeps arbitrary
    /// projections on the fast path instead of falling back to the reader's
    /// candidate scan.
    #[allow(clippy::too_many_arguments)]
    fn payload_columns_for_ranked(
        &self,
        context: &Arc<TaskContext>,
        ranked: Vec<arrow::record_batch::RecordBatch>,
        nprobe: usize,
        parallelism: usize,
        span: &tracing::Span,
        profile: bool,
        partition: usize,
    ) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
        let ranked: Vec<_> = ranked
            .into_iter()
            .filter(|batch| batch.num_rows() > 0)
            .collect();
        if ranked.is_empty() {
            return Ok(Vec::new());
        }
        let kept = take_first_rows(&ranked, self.keep_rows())?;
        if kept.num_rows() == 0 {
            return Ok(Vec::new());
        }
        let counters = VectorSearchCounters::new(&self.metrics, partition);
        counters.ranked.add(kept.num_rows());
        let filters = self.pk_filters(&kept)?;
        let configs =
            self.build_configs(&self.reader_schema(), filters, nprobe, parallelism)?;
        let payload = Self::read_configs(configs, context, span, profile)?;
        let payload_rows: usize = payload.iter().map(|batch| batch.num_rows()).sum();
        counters.payload_rows.add(payload_rows);
        let ordered = order_payload_by_keys(&kept, payload, &self.primary_keys)?;
        ordered
            .iter()
            .map(|batch| project_batch(batch, &self.schema))
            .collect()
    }

    /// `pk = v OR pk = w ...` for every primary-key column of `batch`.
    fn pk_filters(
        &self,
        batch: &arrow::record_batch::RecordBatch,
    ) -> DFResult<Vec<datafusion::logical_expr::Expr>> {
        let mut filters = Vec::with_capacity(self.primary_keys.len());
        for name in &self.primary_keys {
            let index = batch.schema().index_of(name)?;
            let array = batch.column(index);
            let mut values = Vec::with_capacity(batch.num_rows());
            for row in 0..batch.num_rows() {
                values.push(Expr::Literal(
                    ScalarValue::try_from_array(array, row)?,
                    None,
                ));
            }
            filters.push(
                Expr::Column(datafusion::common::Column::new_unqualified(name.clone()))
                    .in_list(values, false),
            );
        }
        Ok(filters)
    }
}

impl ExecutionPlanProperties for LakeSoulVectorSearchExec {
    fn output_partitioning(&self) -> &Partitioning {
        &Partitioning::UnknownPartitioning(1)
    }

    fn output_ordering(&self) -> Option<&LexOrdering> {
        None
    }

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }

    fn pipeline_behavior(&self) -> EmissionType {
        EmissionType::Incremental
    }

    fn equivalence_properties(&self) -> &EquivalenceProperties {
        self.properties.equivalence_properties()
    }
}

impl ExecutionPlan for LakeSoulVectorSearchExec {
    fn name(&self) -> &str {
        "LakeSoulVectorSearchExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(DataFusionError::Internal(
                "LakeSoulVectorSearchExec has no children".to_string(),
            ))
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "LakeSoulVectorSearchExec only supports 1 partition, got {partition}"
            )));
        }
        let (nprobe, parallelism) = context
            .session_config()
            .options()
            .extensions
            .get::<LakeSoulVectorSearchConfig>()
            .map(|options| (options.nprobe, options.parallelism))
            .unwrap_or((64, 1));
        let searched_columns = self
            .vector_search
            .columns
            .iter()
            .map(|column| column.column.as_str())
            .collect::<Vec<_>>()
            .join("+");
        let primary_metric = self
            .vector_search
            .columns
            .first()
            .map(|column| column.metric.as_str())
            .unwrap_or("L2");
        let span = info_span!(
            "vector_search_execute",
            partition,
            column = %searched_columns,
            metric = %primary_metric,
            top_k = self.vector_search.top_k,
            nprobe,
            bucket_group_count = self.file_groups.len(),
            outcome = tracing::field::Empty,
            output_batches = tracing::field::Empty,
            output_rows = tracing::field::Empty,
            error = tracing::field::Empty,
        );
        let entered = span.enter();

        let schema = Arc::clone(&self.schema);
        let partitioned = !self.partition_cols.is_empty();
        let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
        let t_exec = std::time::Instant::now();
        // Fast path: for a primary-key-only projection of the index-only
        // ordering the shard keys themselves are the answer, so the four
        // bucket readers are unnecessary.
        if let Some(batches) =
            self.try_index_only_batches(&context, nprobe, parallelism)?
        {
            if profile {
                debug!(
                    batches = batches.len(),
                    rows = batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                    "vector search served from the index keys"
                );
            }
            let stream = futures::stream::iter(batches.into_iter().map(Ok));
            let stream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream,
            )) as SendableRecordBatchStream;
            drop(entered);
            return Ok(instrument_record_batch_stream(
                stream,
                span,
                "vector_search",
            ));
        }
        // A filter between the scan and the sort: probe the candidates, apply
        // the predicate here and widen the probe until enough rows match, so
        // the plan above sees the top-k matches instead of the top-k
        // candidates that happen to match.
        if let Some(batches) = self.try_filtered_batches(&context, nprobe, parallelism)? {
            if profile {
                debug!(
                    batches = batches.len(),
                    rows = batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                    "vector search served from the filtered candidate probe"
                );
            }
            let stream = futures::stream::iter(batches.into_iter().map(Ok));
            let stream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream,
            )) as SendableRecordBatchStream;
            drop(entered);
            return Ok(instrument_record_batch_stream(
                stream,
                span,
                "vector_search",
            ));
        }
        // Exact re-rank directly on the index keys and the stored-vector
        // decoded-block cache: no per-bucket reader and no merge plan.
        if let Some(batches) = self.try_exact_batches(&context, nprobe, parallelism)? {
            if profile {
                debug!(
                    batches = batches.len(),
                    rows = batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                    "vector search served from the index and the decoded-block cache"
                );
            }
            // The direct read returns the ranking columns; a projection with
            // more columns is completed by reading those columns for the kept
            // rows only (the same second pass the reader path defers).
            let ranking = self.ranking_columns();
            let batches = if self
                .schema
                .fields()
                .iter()
                .any(|field| !ranking.contains(field.name()))
            {
                self.payload_columns_for_ranked(
                    &context,
                    batches,
                    nprobe,
                    parallelism,
                    &span,
                    profile,
                    partition,
                )?
            } else {
                batches
                    .iter()
                    .map(|batch| project_batch(batch, &self.schema))
                    .collect::<DFResult<Vec<_>>>()?
            };
            let stream = futures::stream::iter(batches.into_iter().map(Ok));
            let stream = Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                stream,
            )) as SendableRecordBatchStream;
            drop(entered);
            return Ok(instrument_record_batch_stream(
                stream,
                span,
                "vector_search",
            ));
        }
        // Reader-path selection: a verified table may still need data rows
        // (payload projection or exact re-rank). Validate and pin the source
        // proof first; a valid snapshot keeps the candidate-search and
        // deferred-payload fast path, while an invalid proof falls back to the
        // full exact MOR scan.
        let wants_deferred_payload = self.defers_payload(context.session_config());
        let candidate_snapshot =
            if self.verified_source_mode && !self.verified_source_index_only_eligible() {
                tokio::task::block_in_place(|| {
                    lakesoul_io::session::GLOBAL_RUNTIME
                        .block_on(self.verified_candidate_snapshot(&context))
                })?
            } else {
                None
            };
        let candidate_search = candidate_snapshot.is_some();
        let defer_payload =
            (!self.verified_source_mode || candidate_search) && wants_deferred_payload;
        let verified_full_scan = self.verified_source_mode && !candidate_search;
        // Phase 1 reads only the columns the ranking needs.  When the plan
        // above has no filter between the scan and the sort and a limit, the
        // scan keeps only the rows that limit may return and fetches the
        // payload columns for those rows in a second pass
        // (`lakesoul_vector_search.deferred_payload`).
        let mut ranking_schema = if defer_payload {
            self.ranking_schema()
        } else {
            Arc::clone(&self.file_schema)
        };
        if partitioned {
            // A partitioned read must carry the partition columns in the
            // schema handed to the native reader: `io_partition_schema`
            // resolves every configured range partition against that schema.
            // The reader fills the values from the file group.
            ranking_schema = self.reader_schema();
        }
        if verified_full_scan {
            ranking_schema = self.verified_fallback_schema.clone().ok_or_else(|| {
                DataFusionError::Execution(
                    "verified vector fallback requires the complete source schema".into(),
                )
            })?;
        }
        let t_phase = std::time::Instant::now();
        let configs = if let Some(snapshot) = candidate_snapshot.as_ref() {
            self.build_configs_from_snapshot(
                snapshot,
                &ranking_schema,
                Vec::new(),
                nprobe,
                parallelism,
            )?
        } else {
            self.build_configs(&ranking_schema, Vec::new(), nprobe, parallelism)?
        };
        let build_ms = t_phase.elapsed().as_secs_f64() * 1000.0;
        let t_phase = std::time::Instant::now();
        let candidates = Self::read_configs(configs, &context, &span, profile)?;
        let read_ms = t_phase.elapsed().as_secs_f64() * 1000.0;
        if profile {
            debug!(
                build_ms,
                read_ms,
                total_ms = t_exec.elapsed().as_secs_f64() * 1000.0,
                defer_payload,
                batches = candidates.len(),
                "vector search exec profile"
            );
        }
        // The optimizer removed the distance sort for index-only ordering.
        // The reader attaches the index distance as a reserved column; when no
        // index shard was resolvable there is nothing to order by, so order the
        // candidates here with the exact distance instead. That keeps the
        // result correct (the reader path returns exactly the same ranking)
        // for tables whose index is not maintained, e.g. CDC tables where
        // verified maintenance refuses to publish.
        let index_unavailable = !verified_full_scan
            && self.vector_search.order_by
            && self.vector_search.is_single()
            && candidates.iter().any(|batch| {
                batch
                    .schema()
                    .field_with_name(lakesoul_io::vector::score::VECTOR_DISTANCE_FIELD)
                    .is_err()
            });
        let batches = if verified_full_scan || index_unavailable {
            datafusion::physical_plan::metrics::MetricBuilder::new(&self.metrics)
                .counter(
                    if verified_full_scan {
                        "verified_source_mor_fallback"
                    } else {
                        "vector_search_exact_fallback"
                    },
                    0,
                )
                .add(1);
            let ranked =
                rank_by_exact_distance(&self.vector_search, primary_metric, candidates)?;
            let kept = if !ranked.is_empty()
                && self.vector_search.narrow
                && self.filter.is_none()
                && self.cdc_filter.is_none()
                && self.vector_search.filter.is_none()
                && self.keep_rows() > 0
            {
                vec![take_first_rows(&ranked, self.keep_rows())?]
            } else {
                ranked
            };
            kept.iter()
                .map(|batch| project_batch(batch, &self.schema))
                .collect::<DFResult<Vec<_>>>()?
        } else if defer_payload {
            self.deferred_payload_batches(
                &context,
                candidates,
                nprobe,
                parallelism,
                primary_metric,
                &span,
                profile,
                partition,
            )?
        } else if self.trims_exact_candidates() {
            // Exact re-rank: rank the candidates here and hand only the rows
            // the limit may return to the sort above.  Every candidate's
            // stored vector is already in this batch, so the sort above would
            // evaluate the same distances again over the full candidate set.
            let t_rank = std::time::Instant::now();
            let ranked =
                rank_by_exact_distance(&self.vector_search, primary_metric, candidates)?;
            let kept = if ranked.is_empty() {
                Vec::new()
            } else {
                vec![take_first_rows(&ranked, self.keep_rows())?]
            };
            if profile {
                debug!(
                    rank_ms = t_rank.elapsed().as_secs_f64() * 1000.0,
                    ranked_rows =
                        ranked.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                    kept_rows = kept.iter().map(|batch| batch.num_rows()).sum::<usize>(),
                    "vector search exact rank profile"
                );
            }
            kept
        } else if self.vector_search.order_by && self.vector_search.is_single() {
            order_by_index_distance(candidates, &schema)?
        } else if self.vector_search.order_by {
            // Weighted fusion over several columns: the optimizer removed the
            // distance sort, so the exec has to produce the fused order itself.
            // The per-column index distances are only available for the rows
            // ranked highly by every column (the reader no longer forces the
            // intersection), so rank the candidate union by the stored vectors
            // exactly, then keep the rows the limit may return.
            let ranked =
                rank_by_exact_distance(&self.vector_search, primary_metric, candidates)?;
            if ranked.is_empty() {
                Vec::new()
            } else {
                vec![take_first_rows(&ranked, self.keep_rows())?]
            }
        } else {
            candidates
        };
        let batches = if partitioned {
            batches
                .iter()
                .map(|batch| project_batch(batch, &self.schema))
                .collect::<DFResult<Vec<_>>>()?
        } else {
            batches
        };
        let stream = futures::stream::iter(batches.into_iter().map(Ok));
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, stream))
            as SendableRecordBatchStream;
        drop(entered);
        Ok(instrument_record_batch_stream(
            stream,
            span,
            "vector_search",
        ))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// Merge the per-bucket batches ordered by the reserved index-distance
/// column and project to `output_schema` (dropping the internal column).
///
/// The row count is left to the plan's `Limit` so filters between the scan
/// and the limit keep their semantics.
fn order_by_index_distance(
    batches: Vec<arrow::record_batch::RecordBatch>,
    output_schema: &SchemaRef,
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    use arrow::compute::{
        SortColumn, SortOptions, lexsort_to_indices, take_record_batch,
    };

    let batches: Vec<_> = batches
        .into_iter()
        .filter(|batch| batch.num_rows() > 0)
        .collect();
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let distance_index = batches[0]
        .schema()
        .index_of(lakesoul_io::vector::score::VECTOR_DISTANCE_FIELD)
        .map_err(|error| {
            DataFusionError::Execution(format!(
                "vector index-distance column missing from the scan output: {error}"
            ))
        })?;
    let combined = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
    let indices = lexsort_to_indices(
        &[SortColumn {
            values: Arc::clone(combined.column(distance_index)),
            options: Some(SortOptions {
                // The reader reports every index distance as "smaller is
                // better": sqrt(L2 squared distance) for L2 and the negated
                // dot product for IP.  A fused ordering over several columns
                // is the weighted sum of those, so it is always ascending.
                descending: false,
                nulls_first: false,
            }),
        }],
        None,
    )?;
    let sorted = take_record_batch(&combined, &indices)?;
    let mut columns = Vec::with_capacity(output_schema.fields().len());
    for field in output_schema.fields() {
        let index = sorted.schema().index_of(field.name())?;
        columns.push(Arc::clone(sorted.column(index)));
    }
    Ok(vec![arrow::record_batch::RecordBatch::try_new(
        Arc::clone(output_schema),
        columns,
    )?])
}

impl DisplayAs for LakeSoulVectorSearchExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let columns = self
            .vector_search
            .columns
            .iter()
            .map(|column| column.column.as_str())
            .collect::<Vec<_>>()
            .join("+");
        write!(
            f,
            "LakeSoulVectorSearchExec(vec={}, top_k={}, metric={}, order_by={})",
            columns,
            self.vector_search.top_k,
            self.vector_search
                .columns
                .first()
                .map(|column| column.metric.as_str())
                .unwrap_or("L2"),
            self.vector_search.order_by
        )
    }
}

/// Lease time-to-live for index readers (seconds).
pub(crate) fn lease_ttl() -> std::time::Duration {
    let seconds = std::env::var("LAKESOUL_VECTOR_INDEX_LEASE_TTL_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(300);
    std::time::Duration::from_secs(seconds)
}

/// Owner tag recorded on reader leases.
pub(crate) fn lease_owner() -> String {
    format!(
        "{}:{}",
        std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_string()),
        std::process::id()
    )
}

/// Reconstruct a full file URI for the native reader from the object store
/// URL and the store-relative location.
pub(crate) fn file_uri(
    object_store_url: &ObjectStoreUrl,
    location: &StorePath,
) -> String {
    let url = object_store_url.to_string();
    if url.starts_with("file:") {
        format!("file:///{}", location.as_ref())
    } else {
        format!("{}/{}", url.trim_end_matches('/'), location.as_ref())
    }
}

/// Derive the store prefix (parent directory) from a file URI, preserving
/// the scheme and authority.
pub(crate) fn derive_prefix(first_file: &str) -> String {
    let (scheme, rest) = match first_file.split_once("://") {
        Some((scheme, rest)) => (format!("{scheme}://"), rest),
        None => ("".to_string(), first_file),
    };
    let parent = std::path::Path::new(rest.trim_end_matches('/'))
        .parent()
        .map(|p| p.to_string_lossy().to_string())
        .unwrap_or_default();
    if scheme.is_empty() {
        parent
    } else {
        format!("{scheme}{parent}")
    }
}

/// Render a partition value as the string form used by the native reader.
pub(crate) fn scalar_to_string(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Utf8(Some(s)) => s.clone(),
        ScalarValue::Utf8View(Some(s)) => s.to_string(),
        ScalarValue::Int64(Some(v)) => v.to_string(),
        ScalarValue::Int32(Some(v)) => v.to_string(),
        ScalarValue::Date32(Some(v)) => v.to_string(),
        _ => value.to_string(),
    }
}

/// Counters the deferred payload read reports on the plan's metrics.
struct VectorSearchCounters {
    ranked: datafusion::physical_plan::metrics::Count,
    payload_rows: datafusion::physical_plan::metrics::Count,
}

impl VectorSearchCounters {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        let builder = datafusion::physical_plan::metrics::MetricBuilder::new(metrics);
        Self {
            ranked: builder
                .clone()
                .counter("deferred_payload_ranked", partition),
            payload_rows: builder.counter("deferred_payload_rows", partition),
        }
    }
}

/// True for `FixedSizeList`/`List` columns of 32/64-bit floats, the vector
/// types the exact ranking can read.
/// Squared L2 distance of two stored vectors, eight lanes at a time.
pub(crate) fn row_squared_distance(stored: &[f32], query: &[f32]) -> f32 {
    if stored.len() != query.len() {
        return f32::INFINITY;
    }
    let mut lanes = [0.0f32; 8];
    let mut index = 0;
    while index + 8 <= stored.len() {
        for lane in 0..8 {
            let delta = stored[index + lane] - query[index + lane];
            lanes[lane] += delta * delta;
        }
        index += 8;
    }
    let mut sum: f32 = lanes.iter().sum();
    while index < stored.len() {
        let delta = stored[index] - query[index];
        sum += delta * delta;
        index += 1;
    }
    sum
}

/// Inner product of two stored vectors, eight lanes at a time.
pub(crate) fn row_dot(stored: &[f32], query: &[f32]) -> f32 {
    if stored.len() != query.len() {
        return f32::NEG_INFINITY;
    }
    let mut lanes = [0.0f32; 8];
    let mut index = 0;
    while index + 8 <= stored.len() {
        for lane in 0..8 {
            lanes[lane] += stored[index + lane] * query[index + lane];
        }
        index += 8;
    }
    let mut sum: f32 = lanes.iter().sum();
    while index < stored.len() {
        sum += stored[index] * query[index];
        index += 1;
    }
    sum
}

/// Add one row's exact distance to its score.
fn accumulate_exact_row(
    stored: &[f32],
    query: &[f32],
    ascending: bool,
    scores: &mut [f64],
    row: usize,
) {
    let value = if ascending {
        row_squared_distance(stored, query)
    } else {
        -row_dot(stored, query)
    };
    scores[row] += f64::from(value);
}

/// Accumulate the exact distance of every row of one stored vector column.
///
/// Only the ordering is needed here: the sort above evaluates the same
/// distance again on the rows this scan returns, and `keep_rows` keeps a margin
/// of twice the limit, so this single-precision accumulation cannot change the
/// result.  Null and malformed rows are ranked worst, like the reader path.
pub(crate) fn accumulate_exact_scores(
    array: &arrow::array::ArrayRef,
    query: &[f32],
    ascending: bool,
    scores: &mut [f64],
) -> DFResult<()> {
    use arrow::array::{Array, FixedSizeListArray, Float32Array, ListArray};
    let unsupported = || {
        DataFusionError::Execution(format!(
            "exact re-rank does not support stored column type {}",
            array.data_type()
        ))
    };
    match array.data_type() {
        DataType::FixedSizeList(_, width) => {
            let width = *width as usize;
            let list = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(unsupported)?;
            let values = list.values();
            let values = values
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(unsupported)?;
            let raw = values.values();
            for row in 0..list.len() {
                if list.is_null(row) || width != query.len() {
                    scores[row] = f64::INFINITY;
                    continue;
                }
                let start = list.value_offset(row) as usize;
                accumulate_exact_row(
                    &raw[start..start + width],
                    query,
                    ascending,
                    scores,
                    row,
                );
            }
        }
        DataType::List(_) => {
            let list = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(unsupported)?;
            let values = list.values();
            let values = values
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(unsupported)?;
            let raw = values.values();
            let offsets = list.value_offsets();
            for row in 0..list.len() {
                if list.is_null(row) {
                    scores[row] = f64::INFINITY;
                    continue;
                }
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                accumulate_exact_row(&raw[start..end], query, ascending, scores, row);
            }
        }
        _ => return Err(unsupported()),
    }
    Ok(())
}

/// Probe every loaded shard of one scan for one query, in parallel.
///
/// The shard probe runs on the shared blocking pool: a query does not warrant
/// four fresh OS threads, and the pool threads are already warm.
async fn probe_shards(
    shards: &[LoadedShard],
    query: &[f32],
    top_k: usize,
    nprobe: usize,
    parallelism: usize,
    guard: Option<Arc<IndexReadLeaseGuard>>,
) -> DFResult<Vec<Vec<VectorHit>>> {
    probe_shards_excluding(shards, query, top_k, nprobe, parallelism, None, guard).await
}

async fn probe_shards_excluding(
    shards: &[LoadedShard],
    query: &[f32],
    top_k: usize,
    nprobe: usize,
    parallelism: usize,
    excluded: Option<&[Option<ProbeExclusions>]>,
    guard: Option<Arc<lakesoul_metadata::index_catalog::IndexReadLeaseGuard>>,
) -> DFResult<Vec<Vec<VectorHit>>> {
    let query = Arc::new(query.to_vec());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut tasks = Vec::with_capacity(shards.len());
    for (index, shard) in shards.iter().enumerate() {
        let shard = shard.clone();
        let query = Arc::clone(&query);
        let excluded = excluded
            .and_then(|sets| sets.get(index))
            .and_then(Clone::clone);
        let lease = guard.clone();
        let cancel = Arc::clone(&stop);
        tasks.push(
            lakesoul_io::session::GLOBAL_RUNTIME.spawn_blocking(move || {
                let shard_started = std::time::Instant::now();
                if let Some(lease) = &lease {
                    lease
                        .ensure_valid()
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                }
                let queries: [&[f32]; 1] = [query.as_slice()];
                let result = match excluded {
                    Some(ProbeExclusions::Prepared(plan)) => plan
                        .search_batch_controlled(
                            &queries,
                            top_k,
                            nprobe,
                            parallelism,
                            cancel,
                        ),
                    Some(ProbeExclusions::Keyed(keys)) => shard
                        .search_batch_excluding_controlled(
                            &queries,
                            top_k,
                            nprobe,
                            parallelism,
                            &keys,
                            cancel,
                        ),
                    None => shard.search_batch_controlled(
                        &queries,
                        top_k,
                        nprobe,
                        parallelism,
                        cancel,
                    ),
                }
                .map_err(|error| DataFusionError::External(error.into_boxed_error()));
                if let Some(lease) = &lease {
                    lease
                        .ensure_valid()
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                }
                if std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok() {
                    eprintln!(
                        "[probe-shard] shard={} ms={:.1}",
                        index,
                        shard_started.elapsed().as_secs_f64() * 1000.0
                    );
                }
                result.map(|queries| queries.into_iter().next().unwrap_or_default())
            }),
        );
    }
    drain_vector_tasks(tasks, guard.as_ref(), &stop).await
}

async fn drain_vector_tasks<T>(
    tasks: Vec<tokio::task::JoinHandle<DFResult<T>>>,
    guard: Option<&Arc<IndexReadLeaseGuard>>,
    cancel: &Arc<std::sync::atomic::AtomicBool>,
) -> DFResult<Vec<T>> {
    let mut results = Vec::with_capacity(tasks.len());
    let mut error = None;
    for mut task in tasks {
        let outcome = tokio::select! {
            result = &mut task => result,
            _ = async {
                match guard {
                    Some(guard) => guard.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                cancel.store(true, std::sync::atomic::Ordering::Release);
                error.get_or_insert_with(|| DataFusionError::Execution("vector index read lease was lost".into()));
                task.await
            }
        };
        match outcome {
            Ok(Ok(result)) => results.push(result),
            Ok(Err(failure)) => {
                error.get_or_insert(failure);
            }
            Err(failure) => {
                error.get_or_insert_with(|| {
                    DataFusionError::Execution(format!("vector task failed: {failure}"))
                });
            }
        }
        if error.is_some() {
            cancel.store(true, std::sync::atomic::Ordering::Release);
        }
    }
    if let Some(error) = error {
        return Err(error);
    }
    if let Some(guard) = guard {
        guard
            .ensure_valid()
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
    }
    Ok(results)
}

fn is_float_list(data_type: &DataType) -> bool {
    match data_type {
        DataType::FixedSizeList(field, _) | DataType::List(field) => {
            matches!(field.data_type(), DataType::Float32 | DataType::Float64)
        }
        _ => false,
    }
}

/// Rank the phase-1 candidates by the exact distance the sort above computes.
///
/// The returned batch holds every candidate row in ranking order; the caller
/// keeps the rows the plan's limit may return.  Inner-product columns are
/// negated so that ascending order is the ranking for both metrics.
fn rank_by_exact_distance(
    request: &VectorSearchRequest,
    metric: &str,
    batches: Vec<arrow::record_batch::RecordBatch>,
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    let batches: Vec<_> = batches
        .into_iter()
        .filter(|batch| batch.num_rows() > 0)
        .collect();
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let combined = arrow::compute::concat_batches(&batches[0].schema(), &batches)?;
    let ascending = metric.eq_ignore_ascii_case("L2");

    let mut scores = vec![0.0f64; combined.num_rows()];
    for column in &request.columns {
        let index = combined
            .schema()
            .index_of(&column.column)
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "vector column '{}' missing from the vector search scan: {error}",
                    column.column
                ))
            })?;
        let query = column
            .query_csv
            .split(',')
            .map(|value| value.trim().parse::<f64>())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "invalid vector search query for '{}': {error}",
                    column.column
                ))
            })?;
        let weight = f64::from(column.weight);
        for (row, score) in scores.iter_mut().enumerate() {
            let distance = vector_values(combined.column(index), row)
                .map(|stored| {
                    if ascending {
                        euclidean_distance(&stored, &query)
                    } else {
                        -inner_product(&stored, &query)
                    }
                })
                .unwrap_or(f64::INFINITY);
            *score += weight * distance;
        }
    }

    let mut indices: Vec<u32> = (0..combined.num_rows() as u32).collect();
    indices.sort_by(|left, right| {
        scores[*left as usize].total_cmp(&scores[*right as usize])
    });
    let indices = arrow::array::UInt32Array::from(indices);
    Ok(vec![arrow::compute::take_record_batch(
        &combined, &indices,
    )?])
}

/// Read one row of a vector column as `f64`s.
fn vector_values(array: &arrow::array::ArrayRef, row: usize) -> Option<Vec<f64>> {
    use arrow::array::{Array, Float32Array, Float64Array, ListArray};

    let (values, start, len) = match array.data_type() {
        DataType::FixedSizeList(_, size) => {
            let list = array
                .as_any()
                .downcast_ref::<arrow::array::FixedSizeListArray>()?;
            if list.is_null(row) {
                return None;
            }
            let width = *size as usize;
            (list.values(), row * width, width)
        }
        DataType::List(_) => {
            let list = array.as_any().downcast_ref::<ListArray>()?;
            if list.is_null(row) {
                return None;
            }
            let offsets = list.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            (list.values(), start, end - start)
        }
        _ => return None,
    };
    let mut vector = Vec::with_capacity(len);
    match values.data_type() {
        DataType::Float32 => {
            let values = values.as_any().downcast_ref::<Float32Array>()?;
            for index in start..start + len {
                vector.push(f64::from(values.value(index)));
            }
        }
        DataType::Float64 => {
            let values = values.as_any().downcast_ref::<Float64Array>()?;
            for index in start..start + len {
                vector.push(values.value(index));
            }
        }
        _ => return None,
    }
    Some(vector)
}

fn euclidean_distance(left: &[f64], right: &[f64]) -> f64 {
    if left.len() != right.len() {
        return f64::INFINITY;
    }
    left.iter()
        .zip(right)
        .map(|(left, right)| (left - right) * (left - right))
        .sum::<f64>()
        .sqrt()
}

fn inner_product(left: &[f64], right: &[f64]) -> f64 {
    left.iter().zip(right).map(|(l, r)| l * r).sum()
}

/// Keep the first `keep` rows of the ranked batches (always one batch).
fn take_first_rows(
    batches: &[arrow::record_batch::RecordBatch],
    keep: usize,
) -> DFResult<arrow::record_batch::RecordBatch> {
    let combined = arrow::compute::concat_batches(&batches[0].schema(), batches)?;
    if combined.num_rows() <= keep {
        Ok(combined)
    } else {
        Ok(combined.slice(0, keep))
    }
}

/// Reorder the phase-2 rows so they follow the ranking of phase 1.
fn order_payload_by_keys(
    ranked: &arrow::record_batch::RecordBatch,
    payload: Vec<arrow::record_batch::RecordBatch>,
    primary_keys: &[String],
) -> DFResult<Vec<arrow::record_batch::RecordBatch>> {
    use std::collections::HashMap;

    let payload: Vec<_> = payload
        .into_iter()
        .filter(|batch| batch.num_rows() > 0)
        .collect();
    if payload.is_empty() {
        return Ok(Vec::new());
    }
    let layout = lakesoul_io::index::key::KeyLayout::from_schema(
        ranked.schema().as_ref(),
        primary_keys,
    )
    .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
    let codec = lakesoul_io::index::key::KeyCodec::new(layout)
        .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
    let ranked_keys = codec
        .encode_batch(ranked)
        .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;

    let combined = arrow::compute::concat_batches(&payload[0].schema(), &payload)?;
    let payload_keys = codec
        .encode_batch(&combined)
        .map_err(|error| DataFusionError::External(error.into_boxed_error()))?;
    let mut positions: HashMap<lakesoul_vector::IndexKey, usize> = HashMap::new();
    for (row, key) in payload_keys.into_iter().enumerate() {
        positions.insert(key, row);
    }

    let indices: Vec<u32> = ranked_keys
        .iter()
        .filter_map(|key| positions.get(key).copied())
        .map(|row| row as u32)
        .collect();
    if indices.len() != ranked_keys.len() {
        warn!(
            missing = ranked_keys.len() - indices.len(),
            "payload rows missing from the deferred vector search read"
        );
    }
    if indices.is_empty() {
        return Ok(Vec::new());
    }
    let indices = arrow::array::UInt32Array::from(indices);
    Ok(vec![arrow::compute::take_record_batch(
        &combined, &indices,
    )?])
}

/// Project a batch onto `schema`, matching columns by name.
fn project_batch(
    batch: &arrow::record_batch::RecordBatch,
    schema: &SchemaRef,
) -> DFResult<arrow::record_batch::RecordBatch> {
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let index = batch.schema().index_of(field.name())?;
        columns.push(Arc::clone(batch.column(index)));
    }
    Ok(arrow::record_batch::RecordBatch::try_new(
        Arc::clone(schema),
        columns,
    )?)
}

#[cfg(test)]
mod reader_reuse_tests {
    use super::*;
    use arrow::array::{Int64Array, RecordBatch};
    use arrow::datatypes::Field;
    use datafusion::execution::runtime_env::RuntimeEnv;
    use datafusion::prelude::{SessionContext, col, lit};
    use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory};
    use parquet::arrow::ArrowWriter;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_vector_sibling_tasks_are_drained() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let stop = Arc::new(AtomicBool::new(false));
        let drained = Arc::new(AtomicBool::new(false));
        let (started, ready) = tokio::sync::oneshot::channel();
        let cancelled = Arc::clone(&stop);
        let finished = Arc::clone(&drained);
        let sibling = lakesoul_io::session::GLOBAL_RUNTIME.spawn_blocking(move || {
            let _ = started.send(());
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            while !cancelled.load(Ordering::Acquire)
                && std::time::Instant::now() < deadline
            {
                std::thread::yield_now();
            }
            finished.store(true, Ordering::Release);
            Ok(())
        });
        ready.await.unwrap();
        let failed = lakesoul_io::session::GLOBAL_RUNTIME
            .spawn_blocking(|| Err(DataFusionError::Execution("probe failed".into())));
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            drain_vector_tasks(vec![failed, sibling], None, &stop),
        )
        .await
        .unwrap();
        assert!(result.is_err());
        assert!(stop.load(Ordering::Acquire));
        assert!(
            drained.load(Ordering::Acquire),
            "failure must wait for admitted I/O to stop"
        );
    }

    fn parquet_bytes(schema: &SchemaRef, reverse: bool, payload_offset: i64) -> Vec<u8> {
        let rows = lakesoul_io::pk_locator::MIN_INDEX_ROWS as i64 + 16;
        let mut ids = (0..rows).collect::<Vec<_>>();
        if reverse {
            ids.reverse();
        }
        let payloads = ids.iter().map(|id| id + payload_offset).collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(payloads)),
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, Arc::clone(schema), None)
            .expect("parquet writer");
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        bytes
    }

    async fn registered_context(
        schema: &SchemaRef,
        reverse: bool,
        payload_offset: i64,
    ) -> Arc<TaskContext> {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        store
            .put(
                &StorePath::from("shared.parquet"),
                parquet_bytes(schema, reverse, payload_offset).into(),
            )
            .await
            .unwrap();
        let runtime = Arc::new(RuntimeEnv::default());
        runtime.register_object_store(
            &url::Url::parse("memory://vector-reader-reuse").unwrap(),
            store,
        );
        let config = crate::create_lakesoul_session_config()
            .unwrap()
            .with_batch_size(7);
        SessionContext::new_with_config_rt(config, runtime).task_ctx()
    }

    fn payloads(batches: &[RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("payload")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn non_search_read_configs_bypass_index_metadata_fault() {
        use crate::udf::vector_search_marker::VectorColumnQuery;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Int64, false),
        ]));
        let context = registered_context(&schema, false, 100).await;
        let client = lakesoul_metadata::MetaDataClient::from_env().await.unwrap();
        let mut exec = LakeSoulVectorSearchExec::try_new(
            Arc::clone(&schema),
            Arc::clone(&schema),
            Arc::clone(&schema),
            Vec::new(),
            vec![vec![PartitionedFile::new("shared.parquet", 0)]],
            vec![Vec::new()],
            ObjectStoreUrl::parse("memory://vector-reader-reuse").unwrap(),
            vec!["id".into()],
            SecretMap::default(),
            String::new(),
            VectorSearchRequest {
                columns: vec![VectorColumnQuery {
                    column: "vec".into(),
                    query_csv: "0,0".into(),
                    metric: "L2".into(),
                    weight: 1.0,
                }],
                top_k: 1,
                order_by: true,
                overfetch: 1,
                narrow: true,
                filter: None,
            },
            None,
            None,
            Some(1),
            client.vector_index_catalog(),
            0,
        )
        .unwrap()
        .with_verified_source_mode(true);
        exec.reject_index_metadata = true;
        // The positive control confirms that actual ANN configurations still
        // require the index catalog and retain its errors rather than deopt to
        // an unpinned search. No global environment fault or lease mutation.
        let error = exec
            .build_configs_with(&schema, Vec::new(), 1, 1, true)
            .unwrap_err();
        assert!(error.to_string().contains("test vector catalog fault"));

        // Verified fallback calls build_configs with search=false. It must
        // resolve the complete native relation despite the same index fault.
        let configs = exec.build_configs(&schema, Vec::new(), 1, 1).unwrap();
        assert_eq!(configs.len(), 1);
        assert!(configs[0].resolved_index_shards_slice().is_empty());
        assert!(configs[0].index_leases().is_empty());
        assert!(
            lakesoul_io::index::options::parse_search_requests(&configs[0]).is_empty()
        );
        assert!(
            configs[0]
                .option(OPTION_KEY_VECTOR_SEARCH_ORDER_BY)
                .is_none()
        );
        let rows = LakeSoulVectorSearchExec::read_configs(
            configs,
            &context,
            &tracing::Span::none(),
            false,
        )
        .unwrap();
        assert_eq!(
            rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
            lakesoul_io::pk_locator::MIN_INDEX_ROWS as usize + 16
        );

        // Filtered candidate payloads already hold their parent snapshot pin;
        // preserve the supplied native PK filter without resolving a new CID.
        let configs = exec
            .build_configs_with(&schema, vec![col("id").eq(lit(42_i64))], 1, 1, false)
            .unwrap();
        assert!(configs[0].resolved_index_shards_slice().is_empty());
        assert!(configs[0].index_leases().is_empty());
        assert!(
            lakesoul_io::index::options::parse_search_requests(&configs[0]).is_empty()
        );
        let rows = LakeSoulVectorSearchExec::read_configs(
            configs,
            &context,
            &tracing::Span::none(),
            false,
        )
        .unwrap();
        assert_eq!(payloads(&rows), vec![142]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn diagnostics_preserve_order_and_path_for_missing_source_proof() {
        use crate::udf::vector_search_marker::VectorColumnQuery;
        use arrow::array::{Float32Builder, ListBuilder};
        use futures::TryStreamExt as _;
        use lakesoul_metadata::index_catalog::CommitMode;

        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("part-diag_0.parquet");
        let mut vectors = ListBuilder::new(Float32Builder::new());
        for x in [2.0, 0.0, 1.0] {
            vectors.values().append_slice(&[x, 0.0]);
            vectors.append(true);
        }
        let rows = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow::array::ArrayRef,
            ),
            ("vec", Arc::new(vectors.finish())),
        ])
        .unwrap();
        let schema = rows.schema();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            Arc::clone(&schema),
            None,
        )
        .unwrap();
        writer.write(&rows).unwrap();
        writer.close().unwrap();
        let location = path.to_str().unwrap().trim_start_matches('/');
        let size = std::fs::metadata(&path).unwrap().len();
        let identity = VectorShardIdentity {
            table_root: format!("file://{}", root.path().display()),
            partition_desc: "-5".into(),
            bucket_id: 0,
        };
        let prefix = identity.prefix_for_column("vec").unwrap();
        let client = lakesoul_metadata::MetaDataClient::from_env().await.unwrap();
        let catalog = client.vector_index_catalog();
        // A legacy metadata-only head has no source proof. It must be rejected
        // before reading even the deliberately unusable index header.
        catalog
            .commit(&prefix, b"legacy", &[], CommitMode::Rebuild)
            .await
            .unwrap();
        let ctx = SessionContext::new();
        let mut exec = LakeSoulVectorSearchExec::try_new(
            Arc::new(Schema::new(vec![schema.field(0).clone()])),
            Arc::clone(&schema),
            Arc::clone(&schema),
            Vec::new(),
            vec![vec![PartitionedFile::new(location, size)]],
            vec![Vec::new()],
            ObjectStoreUrl::parse("file://").unwrap(),
            vec!["id".into()],
            SecretMap::default(),
            String::new(),
            VectorSearchRequest {
                columns: vec![VectorColumnQuery {
                    column: "vec".into(),
                    query_csv: "0,0".into(),
                    metric: "L2".into(),
                    weight: 1.0,
                }],
                top_k: 3,
                order_by: true,
                overfetch: 1,
                narrow: true,
                filter: None,
            },
            None,
            None,
            Some(3),
            catalog.clone(),
            0,
        )
        .unwrap()
        .with_shard_identities(vec![identity])
        .unwrap()
        .with_verified_source_mode(true)
        .with_verified_fallback_schema(schema);
        let mut reference = None;
        for (execution, (enabled, batch, expected_count)) in [
            (false, false, 0),
            (false, true, 0),
            (true, false, 1),
            (true, true, 2),
            (true, true, 3),
        ]
        .into_iter()
        .enumerate()
        {
            exec.diagnostics_enabled = enabled;
            exec.batch_source_proofs_enabled = batch;
            let batches = exec
                .execute(0, ctx.task_ctx())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            if let Some(reference) = &reference {
                assert_eq!(reference, &batches);
            } else {
                let ids = batches[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(ids.values().as_ref(), &[2, 3, 1]);
                reference = Some(batches);
            }
            let metrics = exec.metrics().unwrap();
            let values = |name| {
                metrics
                    .iter()
                    .filter(|m| m.value().name() == name)
                    .map(|m| m.value().as_usize())
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                values("verified_source_mor_fallback")
                    .into_iter()
                    .sum::<usize>(),
                execution + 1,
            );
            if enabled {
                assert_eq!(
                    values("vector_diag_reject_source_proof_missing"),
                    [expected_count]
                );
                assert_eq!(values("vector_diag_snapshot_cache_miss"), [expected_count]);
                assert!(values("vector_diag_snapshot_ns")[0] > 0);
                assert!(values("vector_diag_payload_load_ns").is_empty());
            } else {
                assert!(
                    metrics
                        .iter()
                        .all(|m| !m.value().name().starts_with("vector_diag_"))
                );
                assert!(exec.diagnostic_counters.get().is_none());
            }
        }
        catalog.delete_shard(&prefix).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fallback_reads_keep_registered_stores_isolated() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Int64, false),
        ]));
        // Equal URLs, object paths and Display forms are distinct allocations.
        // Reversing the keys also makes a wrongly shared locator select the
        // wrong row even if it still fetches from the second store.
        let first = registered_context(&schema, false, 100).await;
        let second = registered_context(&schema, true, 200).await;
        let config = LakeSoulIOConfigBuilder::new()
            .with_file("memory://vector-reader-reuse/shared.parquet")
            .with_schema(schema)
            .with_primary_key("id")
            .with_filters(vec![col("id").eq(lit(42_i64))])
            .with_option(lakesoul_io::config::OPTION_KEY_FILE_FILTER_PUSHDOWN, "true")
            .build();
        let span = tracing::Span::none();
        for (context, expected) in [(&first, 142), (&second, 242), (&first, 142)] {
            let batches = LakeSoulVectorSearchExec::read_configs(
                vec![config.clone()],
                context,
                &span,
                false,
            )
            .unwrap();
            assert_eq!(payloads(&batches), vec![expected]);
            // Exercise the scoped bucket-thread branch with the same caller
            // context as well as the single-bucket branch above.
            let batches = LakeSoulVectorSearchExec::read_configs(
                vec![config.clone(), config.clone()],
                context,
                &span,
                false,
            )
            .unwrap();
            assert_eq!(payloads(&batches), vec![expected, expected]);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fallback_reader_rejects_empty_files() {
        let context = SessionContext::new().task_ctx();
        let error = LakeSoulVectorSearchExec::read_configs(
            vec![LakeSoulIOConfigBuilder::new().build()],
            &context,
            &tracing::Span::none(),
            false,
        )
        .unwrap_err();
        assert!(matches!(&error, DataFusionError::External(_)));
        assert!(
            error
                .to_string()
                .contains("LakeSoulReader has the wrong number of files")
        );
    }
}

#[cfg(test)]
mod shard_identity_tests {
    use super::*;
    use crate::udf::vector_search_marker::VectorColumnQuery;

    #[test]
    fn metadata_group_prefixes_ignore_compaction_and_preserve_columns() {
        let files = vec![
            PartitionedFile::new("table/compactdir9/p=wrong/a_7.vortex", 1),
            PartitionedFile::new("table/compactdir10/p=wrong/b_7.vortex", 1),
        ];
        let request = VectorSearchRequest {
            columns: ["vec", "other"]
                .map(|column| VectorColumnQuery {
                    column: column.into(),
                    query_csv: "1,2".into(),
                    metric: "L2".into(),
                    weight: 1.0,
                })
                .to_vec(),
            top_k: 1,
            order_by: false,
            overfetch: 1,
            narrow: true,
            filter: None,
        };
        let identity = VectorShardIdentity {
            table_root: "s3://bucket/table".into(),
            partition_desc: "p=compactdir1,q=a%2Cb".into(),
            bucket_id: 7,
        };
        let groups = GroupFiles::try_new(
            &files,
            &ObjectStoreUrl::parse("s3://bucket").unwrap(),
            &request,
            Some(&identity),
        )
        .unwrap();
        assert_eq!(groups.table_prefix, identity.table_root);
        assert_eq!(groups.shard_identity.as_ref(), Some(&identity));
        assert_eq!(
            groups.index_prefixes,
            vec![
                ("table/_vector_index/vec/p=compactdir1/q=a%2Cb/7".into(), 7),
                (
                    "table/p=compactdir1/q=a%2Cb/_vector_index/vec/-5/7".into(),
                    7
                ),
                (
                    "table/_vector_index/other/p=compactdir1/q=a%2Cb/7".into(),
                    7
                ),
                (
                    "table/p=compactdir1/q=a%2Cb/_vector_index/other/-5/7".into(),
                    7
                ),
            ]
        );
        assert!(groups.file_uris[0].contains("compactdir9"));
        assert!(groups.file_uris[1].contains("compactdir10"));
        let legacy = GroupFiles::try_new(
            &files,
            &ObjectStoreUrl::parse("s3://bucket").unwrap(),
            &request,
            None,
        )
        .unwrap();
        assert_eq!(legacy.shard_identity, None);
        assert_ne!(legacy.index_prefixes, groups.index_prefixes);
    }
}

#[cfg(test)]
mod verified_source_tests {
    use super::*;
    use lakesoul_metadata::index_source::{IndexSourceFile, IndexSourceSchema};

    #[test]
    fn mutation_fast_path_requires_exact_current_source_identity() {
        let identity = VectorShardIdentity {
            table_root: "file:///table".into(),
            partition_desc: "p=1".into(),
            bucket_id: 0,
        };
        let prefix = identity.prefix_for_column("vec").unwrap();
        let files = vec!["file:///table/compactdir1/p=1/part-a_0.vortex".to_string()];
        let proof = IndexSourceSnapshot {
            protocol_version: INDEX_SOURCE_PROTOCOL_VERSION,
            table_id: "table-proof".into(),
            table_path: "/table".into(),
            partition_desc: "p=1".into(),
            column: "vec".into(),
            bucket_id: 0,
            source_partition_version: 9,
            index_epoch: 7,
            schema_identity: "schema".into(),
            codebook_id: "book".into(),
            visibility_complete: true,
            cdc_visibility_complete: false,
            schema: IndexSourceSchema {
                table_schema: "[]".into(),
                partition_spec: "p;id".into(),
                arrow_ipc: vec![],
                arrow_ipc_json_hash: "".into(),
            },
            table_properties: serde_json::json!({"vector_index_epoch":7}),
            metadata_snapshot: vec!["00000000-0000-4000-8000-000000000001".into()],
            source_files: vec![IndexSourceFile {
                path: "/table/compactdir1/p=1/part-a_0.vortex".into(),
                logical_file_order: 0,
            }],
        };
        let view = IndexCommitView {
            shard_id: 1,
            commit_id: 30,
            generation: 2,
            version: 4,
            header: vec![],
            segments: vec![],
            covered_files: None,
            mutation_head: Some("masked.delta".into()),
            mutation_records: 3,
        };
        let head = IndexSourceHeadToken {
            commit_id: 30,
            generation: 2,
            version: 4,
            protocol_version: Some(INDEX_SOURCE_PROTOCOL_VERSION),
            source_partition_version: Some(9),
            current_partition_version: Some(9),
            index_epoch: Some(7),
            codebook_id: Some("book".into()),
            visibility_complete: true,
            table_guard_current: true,
        };
        let valid = |p: Option<&IndexSourceSnapshot>,
                     h: &IndexSourceHeadToken,
                     f: &[String],
                     id: &VectorShardIdentity| {
            verified_source_proof_matches(&prefix, f, Some(id), "vec", 7, &view, p, h)
        };
        assert!(
            valid(Some(&proof), &head, &files, &identity),
            "mutations are safe only with complete current evidence"
        );
        assert!(!valid(None, &head, &files, &identity));
        assert!(verified_source_bound_head_matches(
            7, 9, &view, &proof, &head
        ));
        for changed in [
            IndexSourceHeadToken {
                commit_id: 31,
                ..head.clone()
            },
            IndexSourceHeadToken {
                current_partition_version: Some(10),
                ..head.clone()
            },
            IndexSourceHeadToken {
                index_epoch: Some(8),
                ..head.clone()
            },
            IndexSourceHeadToken {
                codebook_id: Some("other".into()),
                ..head.clone()
            },
            IndexSourceHeadToken {
                generation: head.generation + 1,
                ..head.clone()
            },
            IndexSourceHeadToken {
                version: head.version + 1,
                ..head.clone()
            },
            IndexSourceHeadToken {
                protocol_version: None,
                ..head.clone()
            },
            IndexSourceHeadToken {
                source_partition_version: Some(8),
                ..head.clone()
            },
            IndexSourceHeadToken {
                table_guard_current: false,
                ..head.clone()
            },
            IndexSourceHeadToken {
                visibility_complete: false,
                ..head.clone()
            },
        ] {
            assert!(!valid(Some(&proof), &changed, &files, &identity));
            assert!(!verified_source_bound_head_matches(
                7, 9, &view, &proof, &changed
            ));
        }
        assert!(!valid(
            Some(&proof),
            &head,
            &["file:///other/part-a_0.vortex".into()],
            &identity
        ));
        assert!(!valid(
            Some(&proof),
            &head,
            &files,
            &VectorShardIdentity {
                bucket_id: 1,
                ..identity.clone()
            }
        ));
        assert!(!valid(
            Some(&IndexSourceSnapshot {
                visibility_complete: false,
                ..proof.clone()
            }),
            &head,
            &files,
            &identity
        ));
    }
}
