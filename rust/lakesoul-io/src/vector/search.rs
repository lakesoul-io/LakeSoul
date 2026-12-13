// SPDX-FileCopyrightText: 2025 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Vector similarity search via rabitq-rs IVF+RaBitQ index.
//!
//! The catalog is resolved by the caller (which has metadata access); this
//! module searches an already-resolved [`ResolvedIndex`] and derives index
//! prefixes from data file paths through the shared index framework.
//!
//! Low-level callers must pin every exact resolved commit ID before calling
//! these APIs, retain that renewable pin through the final search/payload read,
//! and cancel/check validity before returning results. Cached `LoadedShard`
//! handles may defer cluster I/O and do not themselves prove object lifetime.
//! This metadata-independent module never acquires catalog pins implicitly.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use lakesoul_common::IndexKind;
use lakesoul_common::misc::SecretMap;
use lakesoul_vector::LazyIvfIndex;
use lakesoul_vector::rabitq::ivf::PreparedIvfExclusions;
use lakesoul_vector::rabitq::math::{dot, l2_distance_sqr};
use lakesoul_vector::rabitq::mutation::{load_state, load_state_for_eager_search};
use lakesoul_vector::rabitq::segment::{IndexHeader, IndexStore, SegmentEntry};
use lakesoul_vector::{IndexKey, IvfRabitqIndex, Metric, RabitqError, SearchParams};
use object_store::ObjectStore;
use tracing::{debug, info, warn};

use crate::Result as IoResult;
use crate::cache::store_namespace::{StoreCacheNamespace, store_cache_namespace};
use crate::config::LakeSoulIOConfig;
use crate::index::cache::{self, IndexCacheEntry};
use crate::index::commit::ResolvedIndex;
use crate::index::key::{KeyCodec, KeyLayout};
use crate::index::reader::read_shard_batches;
use crate::vector::reader::extract_vector_batch;

use crate::index::options::{SearchRequest, option_key};
use crate::index::prefix::{canonical_index_prefix, derive_index_prefixes};

/// Explicit reader option carrying the metadata identity of one logical shard.
pub const OPTION_KEY_VECTOR_SHARD_IDENTITY: &str = "vector_search_shard_identity";

/// Compatibility name for the explicit logical shard option.
pub const OPTION_KEY_VECTOR_SEARCH_SHARD_IDENTITY: &str =
    OPTION_KEY_VECTOR_SHARD_IDENTITY;

/// Logical vector shard identity, independent of physical data-file parents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VectorShardIdentity {
    pub table_root: String,
    pub partition_desc: String,
    pub bucket_id: u32,
}

impl VectorShardIdentity {
    /// Return the canonical prefix for one indexed column.
    pub fn prefix_for_column(&self, column: &str) -> IoResult<String> {
        canonical_index_prefix(
            &self.table_root,
            &self.partition_desc,
            self.bucket_id,
            IndexKind::Vector,
            column,
        )
    }

    /// File-derived ("legacy") layout of this shard's index directory.
    ///
    /// Builders that derive the prefix from the data files put a partitioned
    /// table's index inside the partition directory instead of under the
    /// canonical index root. Readers probe both layouts so existing indexes
    /// stay reachable.
    pub fn legacy_prefix_for_column(&self, column: &str) -> IoResult<String> {
        crate::vector::prefix::legacy_partition_index_prefix(
            &self.table_root,
            &self.partition_desc,
            self.bucket_id,
            IndexKind::Vector,
            column,
        )
    }
}

/// Why a shard could not be loaded from its commit.
#[derive(Debug)]
enum ShardLoadError {
    Mutation(RabitqError),
    Index(RabitqError),
}

/// Events from actual shard initialization, not cache lookups or waiters.
#[derive(Clone, Copy, Debug)]
pub enum VectorShardLoadEvent {
    EagerLoaderStarted,
    LazyLoaderStarted,
    /// Wall time spent loading and merging mutation records, if a head exists.
    MutationLoad(Duration),
    /// Wall time for eager segment reads, decoding, merging, and index assembly.
    EagerSegmentLoadAndAssembly(Duration),
}

type ShardLoadObserver<'a> = &'a (dyn Fn(VectorShardLoadEvent) + Sync + 'a);

struct ShardLoadTimer<'a> {
    observer: ShardLoadObserver<'a>,
    event: fn(Duration) -> VectorShardLoadEvent,
    started: Instant,
}

impl Drop for ShardLoadTimer<'_> {
    fn drop(&mut self) {
        (self.observer)((self.event)(self.started.elapsed()));
    }
}

/// Maximum number of vector index shards that may be materialized from object
/// storage at the same time.
///
/// Eager loading materializes a shard's whole index in memory (over 400 MB per
/// bucket for a 10M-row, 768-dim table).  A query that probes every bucket runs
/// one loader per bucket; without a bound the process allocates
/// `buckets × shard_bytes` simultaneously, which is exactly what OOM-killed the
/// 16-bucket session query on a 6.8 GiB host.  `LAKESOUL_VECTOR_INDEX_LOAD_CONCURRENCY`
/// overrides the default.  Keep this small enough for the host's RAM, but above
/// one so cold multi-shard loads still overlap their network I/O.
fn index_load_concurrency() -> usize {
    static PERMITS: LazyLock<usize> = LazyLock::new(|| {
        std::env::var("LAKESOUL_VECTOR_INDEX_LOAD_CONCURRENCY")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(2)
    });
    *PERMITS
}

/// Concurrency for *opening* lazy shards (directory-only loads).
///
/// A lazy open materializes only the centroid directory (a few MB per shard)
/// and no cluster payloads, so it does not carry the eager-loader OOM risk.
/// Bounding it at two waves of sixteen serialized the directory reads of a
/// 16-bucket query into 8 waves (~10 s cold on MinIO); opening up to 32 shards
/// concurrently cuts that to one wave while keeping memory tiny.
fn lazy_open_concurrency() -> usize {
    static PERMITS: LazyLock<usize> = LazyLock::new(|| {
        std::env::var("LAKESOUL_VECTOR_LAZY_OPEN_CONCURRENCY")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(32)
    });
    *PERMITS
}

fn lazy_open_semaphore() -> &'static tokio::sync::Semaphore {
    static SEMAPHORE: LazyLock<tokio::sync::Semaphore> =
        LazyLock::new(|| tokio::sync::Semaphore::new(lazy_open_concurrency()));
    &SEMAPHORE
}

fn index_load_semaphore() -> &'static tokio::sync::Semaphore {
    static SEMAPHORE: LazyLock<tokio::sync::Semaphore> =
        LazyLock::new(|| tokio::sync::Semaphore::new(index_load_concurrency()));
    &SEMAPHORE
}

async fn measure_shard_load<T>(
    observer: Option<ShardLoadObserver<'_>>,
    event: fn(Duration) -> VectorShardLoadEvent,
    load: impl Future<Output = T>,
) -> T {
    // The guard also reports elapsed time if the load fails or is cancelled.
    // With no observer there is no clock read or allocation.
    let _timer = observer.map(|observer| ShardLoadTimer {
        observer,
        event,
        started: Instant::now(),
    });
    load.await
}

/// A loaded vector index shard plus the commit it was loaded from.
pub struct CachedVectorIndex {
    pub commit_id: i64,
    pub index: IvfRabitqIndex,
    pub bytes: usize,
}

impl IndexCacheEntry for CachedVectorIndex {
    fn commit_id(&self) -> i64 {
        self.commit_id
    }

    fn memory_bytes(&self) -> usize {
        self.bytes
    }
}

/// Query-independent coverage of one immutable vector commit. Coverage is
/// derived from the current resolved descriptor on each request, not stored in
/// the shared payload cache: another catalog bridge may have primed that cache
/// without the commit-level coverage that this request carries.
#[derive(Default)]
struct CoveredFiles<'a> {
    names: HashSet<&'a str>,
}

impl<'a> CoveredFiles<'a> {
    fn from_segments(segments: &'a [SegmentEntry]) -> Self {
        Self {
            names: segments
                .iter()
                .flat_map(|segment| &segment.data_files)
                .map(|file| file.rsplit('/').next().unwrap_or(file.as_str()))
                .collect(),
        }
    }

    fn pending(&self, active: &[String]) -> Vec<String> {
        if self.names.is_empty() {
            // Legacy segments have unknown coverage, not empty coverage.
            return Vec::new();
        }
        active
            .iter()
            .filter(|file| !self.names.contains(file.rsplit('/').next().unwrap_or(file)))
            .cloned()
            .collect()
    }
}

// Keep the public CachedVectorIndex shape unchanged. The private cache entry
// holds the exact index allocation borrowed by snapshot-local prepared masks.
struct LoadedVectorShard {
    index: Arc<IvfRabitqIndex>,
    commit_id: i64,
    bytes: usize,
    dim: usize,
    metric: Metric,
    /// Key layout the shard was built with; a cache hit must not serve a
    /// table whose layout changed.
    key_kind: u64,
}

impl IndexCacheEntry for LoadedVectorShard {
    fn commit_id(&self) -> i64 {
        self.commit_id
    }

    fn memory_bytes(&self) -> usize {
        self.bytes + std::mem::size_of::<Self>()
    }
}

/// One search hit: the stored index key and its score.
#[derive(Debug, Clone)]
pub struct VectorHit {
    pub key: IndexKey,
    /// Estimated distance (lower is closer for L2; see the metric).
    pub score: f32,
    /// Segment version the entry came from; the newest entry of a key wins
    /// when several delta segments contain it.
    pub version: u32,
    /// Catalog revision the entry's segment was published at.  Unlike
    /// [`version`](Self::version) this is comparable across clusters, so it
    /// ranks duplicate keys from different clusters.
    pub birth_version: u64,
}

/// Search one resolved shard (base + deltas of its current commit).
///
/// Returns `Ok(None)` when the shard's stored key layout does not match
/// `expected_key_kind` (or its header cannot be read), i.e. the search
/// results could not be turned into row lookups; the caller then scans
/// normally instead of narrowing.
#[allow(clippy::too_many_arguments)]
pub async fn search_resolved_shard(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    query: &[f32],
    top_k: usize,
    nprobe: usize,
    parallelism: usize,
    expected_key_kind: u64,
) -> IoResult<Option<Vec<VectorHit>>> {
    let Some(entry) = load_resolved_shard(store, resolved, expected_key_kind).await?
    else {
        return Ok(None);
    };
    search_loaded_index(
        &entry.index,
        &resolved.index_prefix,
        query,
        top_k,
        nprobe,
        parallelism,
    )
    .map(Some)
}

/// Search one resolved shard for several query vectors at once.
///
/// Same contract as [`search_resolved_shard`], except that the shard is
/// loaded (or taken from the index cache) once and every query is searched
/// against that one index.  A batch therefore pays the per-shard setup once
/// instead of once per query, which is where the DataFusion scan spends most
/// of its CPU for a single query.
#[allow(clippy::too_many_arguments)]
pub async fn search_resolved_shard_batch(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    queries: &[Vec<f32>],
    top_k: usize,
    nprobe: usize,
    parallelism: usize,
    expected_key_kind: u64,
) -> IoResult<Option<Vec<Vec<VectorHit>>>> {
    let Some(entry) = load_resolved_shard(store, resolved, expected_key_kind).await?
    else {
        return Ok(None);
    };
    if queries.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let params = SearchParams::new(top_k, nprobe).with_parallelism(parallelism);
    let refs: Vec<&[f32]> = queries.iter().map(Vec::as_slice).collect();
    let mut per_query = Vec::with_capacity(queries.len());
    for result in entry.index.batch_search(&refs, params) {
        let results = result.map_err(|e| {
            rootcause::report!(
                "vector search failed at '{}': {:?}",
                resolved.index_prefix,
                e
            )
        })?;
        per_query.push(results.into_iter().map(vector_hit).collect::<Vec<_>>());
    }
    info!(
        "Vector batch search at '{}': {} queries (nprobe={})",
        resolved.index_prefix,
        queries.len(),
        nprobe
    );
    Ok(Some(per_query))
}

fn vector_hit(result: lakesoul_vector::SearchResult) -> VectorHit {
    VectorHit {
        key: result.id,
        score: result.score,
        version: result.version,
        birth_version: result.birth_version,
    }
}

async fn load_resolved_shard(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    expected_key_kind: u64,
) -> IoResult<Option<Arc<LoadedVectorShard>>> {
    Ok(
        load_resolved_shard_with_segments(store, resolved, expected_key_kind)
            .await?
            .map(|(shard, _segments)| shard),
    )
}

async fn load_resolved_shard_with_segments(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    expected_key_kind: u64,
) -> IoResult<Option<(Arc<LoadedVectorShard>, Vec<SegmentEntry>)>> {
    if !resolved.is_kind(IndexKind::Vector) {
        return Err(rootcause::report!(
            "resolved index '{}' is not a vector index",
            resolved.index_prefix
        ));
    }
    let header = match IndexHeader::deserialize(&resolved.header) {
        Ok(header) => header,
        Err(e) => {
            warn!(
                "vector index at '{}' has an unreadable header ({}); scanning \
                 without the index",
                resolved.index_prefix, e
            );
            return Ok(None);
        }
    };
    let segments: Vec<SegmentEntry> = match resolved.segments_as() {
        Ok(segments) => segments,
        Err(error) => {
            return Err(rootcause::report!(
                "invalid vector index segment list at '{}': {error}",
                resolved.index_prefix
            ));
        }
    };
    let Some(shard) = load_shard(
        store,
        &resolved.index_prefix,
        resolved.commit_id,
        resolved.version,
        &header,
        &segments,
        resolved.mutation_head.as_deref(),
        resolved.mutation_records,
        expected_key_kind,
        None,
    )
    .await?
    else {
        return Ok(None);
    };
    Ok(Some((shard, segments)))
}

/// Load (or take from the cache) one shard described by its typed commit
/// pieces.
///
/// [`load_resolved_shard`] needs the serialized transport form, which the
/// catalog layer can hand over as JSON.  A caller that already holds the
/// parsed segments (the DataFusion layer keeps the typed catalog view) calls
/// this instead and skips serializing a thousand segment entries per query.
#[allow(clippy::too_many_arguments)]
async fn load_shard(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    commit_id: i64,
    revision: u64,
    header: &IndexHeader,
    segments: &[SegmentEntry],
    mutation_head: Option<&str>,
    mutation_records: u32,
    expected_key_kind: u64,
    observer: Option<ShardLoadObserver<'_>>,
) -> IoResult<Option<Arc<LoadedVectorShard>>> {
    if header.key_kind != expected_key_kind {
        warn!(
            "vector index at '{}' was built with key kind {:#x} but the table \
             now uses {:#x}; scanning without the index",
            index_prefix, header.key_kind, expected_key_kind
        );
        return Ok(None);
    }
    let prefix = index_prefix.trim_end_matches('/').to_string();
    let error_prefix = index_prefix.to_string();
    let namespace = store_cache_namespace(store);
    let entry = cache::get_or_load_scoped(
        IndexKind::Vector,
        &prefix,
        namespace,
        commit_id,
        || {
            // Copied only on a cache miss: a hit must not rebuild coverage or
            // clone the segment list.
            let store = store.clone();
            let prefix = prefix.clone();
            let header = header.clone();
            let segments = segments.to_vec();
            let mutation_head = mutation_head.map(str::to_owned);
            let observe = observer;
            async move {
                // Bound concurrent materializations: see `index_load_concurrency`.
                // The permit is held for the whole load (including the object
                // store reads) and released when the shard is assembled.
                let _load_permit =
                    index_load_semaphore().acquire().await.map_err(|_| {
                        ShardLoadError::Index(RabitqError::Io(
                            "vector index load semaphore was closed".to_string(),
                        ))
                    })?;
                if let Some(observe) = observe {
                    observe(VectorShardLoadEvent::EagerLoaderStarted);
                }
                // Index files are immutable: route their reads through the
                // persistent local SSD cache.  This only wraps index loading; the
                // session object store used for data files is left untouched.
                let index_store = crate::index::ssd_cache::wrap(store);
                let istore = IndexStore::new(index_store, prefix);
                let mutation = match mutation_head.as_deref() {
                    Some(head) => Some(
                        measure_shard_load(
                            observe,
                            VectorShardLoadEvent::MutationLoad,
                            load_state_for_eager_search(
                                &istore,
                                head,
                                mutation_records,
                                revision,
                            ),
                        )
                        .await
                        .map_err(ShardLoadError::Mutation)?,
                    ),
                    None => None,
                };
                let index = measure_shard_load(
                    observe,
                    VectorShardLoadEvent::EagerSegmentLoadAndAssembly,
                    IvfRabitqIndex::load_from_segments_with_mutations(
                        &istore,
                        &header,
                        &segments,
                        mutation.as_ref(),
                    ),
                )
                .await
                .map_err(ShardLoadError::Index)?;
                let bytes = index.memory_bytes();
                Ok::<LoadedVectorShard, ShardLoadError>(LoadedVectorShard {
                    index: Arc::new(index),
                    commit_id,
                    bytes,
                    dim: header.dim,
                    metric: header.metric,
                    key_kind: header.key_kind,
                })
            }
        },
    )
    .await;
    let entry = match entry {
        Ok(entry) => entry,
        Err(error) => {
            return match error.as_ref() {
                ShardLoadError::Mutation(error) => {
                    // Without the mutation chain the masks cannot hide
                    // logically deleted keys, so do not silently serve an
                    // index that still contains them.
                    warn!(
                        "vector index at '{}' has an unreadable mutation \
                         chain ({}); scanning without the index",
                        error_prefix, error
                    );
                    Ok(None)
                }
                ShardLoadError::Index(error) => Err(rootcause::report!(
                    "failed to load vector index at '{}': {:?}",
                    error_prefix,
                    error
                )),
            };
        }
    };
    Ok(Some(entry))
}

/// Search one shard from its typed catalog pieces.
///
/// Same contract as [`search_resolved_shard`], except that the caller passes
/// the parsed header and segment list instead of the serialized transport
/// form.  The DataFusion layer keeps the typed view in memory, so a
/// single-query scan no longer serializes the whole segment list (one entry
/// per cluster, i.e. thousands per shard) and parses it back.
#[allow(clippy::too_many_arguments)]
pub async fn search_typed_shard(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    commit_id: i64,
    version: u64,
    header: &[u8],
    segments: &[SegmentEntry],
    mutation_head: Option<String>,
    mutation_records: u32,
    query: &[f32],
    top_k: usize,
    nprobe: usize,
    parallelism: usize,
    expected_key_kind: u64,
) -> IoResult<Option<Vec<VectorHit>>> {
    let header = match IndexHeader::deserialize(header) {
        Ok(header) => header,
        Err(e) => {
            warn!(
                "vector index at '{}' has an unreadable header ({}); scanning \
                 without the index",
                index_prefix, e
            );
            return Ok(None);
        }
    };
    let Some(entry) = load_shard(
        store,
        index_prefix,
        commit_id,
        version,
        &header,
        segments,
        mutation_head.as_deref(),
        mutation_records,
        expected_key_kind,
        None,
    )
    .await?
    else {
        return Ok(None);
    };
    let hits = search_loaded_index(
        &entry.index,
        index_prefix,
        query,
        top_k,
        nprobe,
        parallelism,
    )?;
    Ok(Some(hits))
}

/// Lazy-cluster shards are cached separately from the eager index cache: the
/// handle is only a centroid selector plus a reference to the shared cluster
/// cache, so it stays small even for a 10M-row index.
static LAZY_SHARDS: LazyLock<std::sync::Mutex<HashMap<String, Arc<LazyIvfIndex>>>> =
    LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

fn lazy_shard_key(
    prefix: &str,
    namespace: &StoreCacheNamespace,
    commit_id: i64,
    key_kind: u64,
) -> String {
    format!(
        "{prefix}\0{}\0{commit_id}\0{key_kind:016x}",
        namespace.token()
    )
}

fn lazy_shard_get(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    commit_id: i64,
    key_kind: u64,
) -> Option<Arc<LazyIvfIndex>> {
    let namespace = store_cache_namespace(store);
    LAZY_SHARDS
        .lock()
        .ok()?
        .get(&lazy_shard_key(prefix, &namespace, commit_id, key_kind))
        .cloned()
}

fn lazy_shard_put(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
    commit_id: i64,
    key_kind: u64,
    shard: Arc<LazyIvfIndex>,
) {
    let namespace = store_cache_namespace(store);
    if let Ok(mut cache) = LAZY_SHARDS.lock() {
        if cache.len() >= 16 {
            cache.clear();
        }
        cache.insert(
            lazy_shard_key(prefix, &namespace, commit_id, key_kind),
            shard,
        );
    }
}

/// Drop the lazy shard handles and cluster cache of one index prefix.
///
/// Called after `drop_vector_index` removes the shard so this process cannot
/// keep serving it from memory.
pub fn invalidate_lazy_shard(prefix: &str) {
    let prefix = prefix.trim_end_matches('/');
    if let Ok(mut cache) = LAZY_SHARDS.lock() {
        let key_prefix = format!("{prefix}\0");
        cache.retain(|key, _| !key.starts_with(&key_prefix));
    }
    lakesoul_vector::rabitq::ivf::lazy::invalidate_prefix(prefix);
}

/// Lazy loading is for shards whose index is too large to keep eagerly.
/// Small/medium shards use the eager index cache, which has much lower
/// per-query overhead. `LAKESOUL_VECTOR_LAZY_INDEX=0/1` forces either mode.
#[allow(dead_code)]
fn lazy_index_enabled(_cluster_count: usize, _segments: &[SegmentEntry]) -> bool {
    use lakesoul_vector::cache_config::LazyMode;
    match lakesoul_vector::cache_config::config().lazy_mode() {
        LazyMode::Always => true,
        LazyMode::Never => false,
        // Default to lazy: a decoded shard can exceed the L1 budget even when
        // the serialized index is small, and eager then reloads the whole
        // shard per query. `LAKESOUL_VECTOR_LAZY_INDEX=0` remains as an
        // explicit debug escape hatch.
        LazyMode::Auto => true,
    }
}

#[allow(clippy::too_many_arguments)]
async fn load_lazy_shard(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    commit_id: i64,
    revision: u64,
    header: &IndexHeader,
    segments: &[SegmentEntry],
    mutation_head: Option<&str>,
    mutation_records: u32,
    expected_key_kind: u64,
    observer: Option<ShardLoadObserver<'_>>,
) -> IoResult<Option<Arc<LazyIvfIndex>>> {
    let prefix = index_prefix.trim_end_matches('/').to_string();
    if let Some(shard) = lazy_shard_get(store, &prefix, commit_id, expected_key_kind) {
        return Ok(Some(shard));
    }
    // Lazy loaders materialize only the centroid directory (small), so they
    // get a wider concurrency bound than eager whole-shard loads.
    let _load_permit = lazy_open_semaphore()
        .acquire()
        .await
        .map_err(|_| rootcause::report!("vector index load semaphore was closed"))?;
    if let Some(observe) = observer {
        observe(VectorShardLoadEvent::LazyLoaderStarted);
    }
    let index_store = IndexStore::new(
        crate::index::ssd_cache::wrap(Arc::clone(store)),
        prefix.clone(),
    );
    let mutation = match mutation_head {
        Some(head) => Some(
            measure_shard_load(
                observer,
                VectorShardLoadEvent::MutationLoad,
                load_state(&index_store, Some(head), mutation_records, revision),
            )
            .await
            .map_err(|error| {
                rootcause::report!(
                    "failed to load vector index mutation state at '{}': {}",
                    prefix,
                    error
                )
            })?,
        ),
        None => None,
    };
    match LazyIvfIndex::open(
        crate::index::ssd_cache::wrap(Arc::clone(store)),
        &prefix,
        commit_id,
        header,
        segments,
        mutation,
    )
    .await
    {
        Ok(shard) => {
            let shard = Arc::new(shard);
            // Warm the remaining clusters in the background after the first
            // lazy open. Random follow-up queries otherwise fetch a fresh set
            // of probe clusters from object storage every time.
            shard.schedule_warm_all();
            lazy_shard_put(
                store,
                &prefix,
                commit_id,
                expected_key_kind,
                Arc::clone(&shard),
            );
            Ok(Some(shard))
        }
        Err(error) => {
            debug!(
                index_prefix = %prefix,
                %error,
                "lazy cluster index unavailable; using eager index load"
            );
            Ok(None)
        }
    }
}

/// A loaded shard that any thread can search.
///
/// The handle wraps either the eager in-memory index or the lazy
/// cluster-at-a-time index; [`Self::search_batch`] is synchronous so a caller
/// can probe several shards from its own threads without moving async futures
/// between threads.
#[derive(Clone)]
pub struct LoadedShard {
    kind: Arc<LoadedShardKind>,
}

#[derive(Clone)]
enum LoadedShardKind {
    Eager(Arc<LoadedVectorShard>),
    Lazy(Arc<LazyIvfIndex>),
}

/// Snapshot-local exclusions tied to an exact loaded shard and frozen key set.
/// The core plan owns its reservation even if the snapshot is evicted during
/// a probe. Lazy callers must still hold the exact index read lease.
pub struct PreparedShardExclusions {
    shard: LoadedShard,
    plan: PreparedIvfExclusions,
}

impl PreparedShardExclusions {
    // Charge the wrapper's shard handle and the Arc header its caller may use.
    const OVERHEAD: usize =
        std::mem::size_of::<LoadedShard>() + 2 * std::mem::size_of::<usize>();

    /// Incremental mask reservation to charge to the owning snapshot.
    pub fn reserved_bytes(&self) -> usize {
        self.plan.reserved_bytes() + Self::OVERHEAD
    }

    /// Search this exact shard using only this plan's immutable tail keys.
    pub fn search_batch_controlled(
        &self,
        queries: &[&[f32]],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
        cancel: Arc<AtomicBool>,
    ) -> IoResult<Vec<Vec<VectorHit>>> {
        let params = SearchParams::new(top_k, nprobe).with_parallelism(parallelism);
        let results = if matches!(self.shard.kind.as_ref(), LoadedShardKind::Eager(_))
            && uses_direct_eager_probe(queries.len())
        {
            vec![self.plan.search_controlled(queries[0], params, cancel)]
        } else {
            self.plan.search_batch_controlled(queries, params, cancel)
        };
        collect_exclusion_hits(results)
    }
}

fn uses_direct_eager_probe(query_count: usize) -> bool {
    query_count == 1
        && !std::env::var("LAKESOUL_VECTOR_PROBE_DIRECT").is_ok_and(|value| value == "0")
}

fn collect_exclusion_hits(
    results: Vec<Result<Vec<lakesoul_vector::SearchResult>, RabitqError>>,
) -> IoResult<Vec<Vec<VectorHit>>> {
    results
        .into_iter()
        .map(|result| {
            result
                .map(|hits| hits.into_iter().map(vector_hit).collect())
                .map_err(|error| rootcause::report!("vector search failed: {error}"))
        })
        .collect()
}

impl LoadedShard {
    fn eager(inner: Arc<LoadedVectorShard>) -> Self {
        Self {
            kind: Arc::new(LoadedShardKind::Eager(inner)),
        }
    }

    fn lazy(inner: Arc<LazyIvfIndex>) -> Self {
        Self {
            kind: Arc::new(LoadedShardKind::Lazy(inner)),
        }
    }

    /// Vector dimension the shard was built for.
    pub fn dim(&self) -> usize {
        match self.kind.as_ref() {
            LoadedShardKind::Eager(inner) => inner.dim,
            LoadedShardKind::Lazy(inner) => inner.dim(),
        }
    }

    /// In-memory footprint of the loaded index, for cache budgeting.
    pub fn memory_bytes(&self) -> usize {
        match self.kind.as_ref() {
            LoadedShardKind::Eager(inner) => inner.bytes,
            LoadedShardKind::Lazy(inner) => inner.memory_bytes(),
        }
    }

    /// Shared diagnostics-aware entry for native SQL/Python batch execution.
    pub fn search_batch_with_options(
        &self,
        queries: &[&[f32]],
        top_k: usize,
        nprobe: usize,
        options: &lakesoul_vector::rabitq::ivf::BatchSearchOptions,
    ) -> IoResult<(
        Vec<Vec<VectorHit>>,
        lakesoul_vector::rabitq::ivf::BatchSearchDiagnostics,
    )> {
        let params =
            SearchParams::new(top_k, nprobe).with_parallelism(options.parallelism);
        let output = match self.kind.as_ref() {
            LoadedShardKind::Eager(inner) => inner
                .index
                .batch_search_with_options(queries, params, options),
            LoadedShardKind::Lazy(inner) => {
                inner.search_batch_with_options(queries, params, options)
            }
        };
        let hits = output
            .results
            .into_iter()
            .map(|result| {
                result
                    .map(|hits| hits.into_iter().map(vector_hit).collect())
                    .map_err(|error| {
                        rootcause::report!("native batch search failed: {error}")
                    })
            })
            .collect::<IoResult<Vec<_>>>()?;
        Ok((hits, output.diagnostics))
    }

    /// Search a bounded multi-query window, with cancellation observed by
    /// the CPU kernel and lazy cluster loads. Does not execute SQL per query.
    pub fn search_batch_controlled(
        &self,
        queries: &[&[f32]],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
        cancel: Arc<std::sync::atomic::AtomicBool>,
    ) -> IoResult<Vec<Vec<VectorHit>>> {
        let phase = std::time::Instant::now();
        let results = match self.kind.as_ref() {
            LoadedShardKind::Eager(inner) if uses_direct_eager_probe(queries.len()) => {
                // An empty exclusion set keeps every durable-live row while
                // retaining cancellation and the original direct probe order.
                let params =
                    SearchParams::new(top_k, nprobe).with_parallelism(parallelism);
                vec![inner.index.search_excluding_controlled(
                    queries[0],
                    params,
                    &HashSet::new(),
                    cancel,
                )]
            }
            LoadedShardKind::Eager(inner) => inner.index.batch_search_controlled(
                queries,
                SearchParams::new(top_k, nprobe).with_parallelism(parallelism),
                cancel,
            ),
            LoadedShardKind::Lazy(inner) => {
                inner.search_batch_controlled(queries, top_k, nprobe, parallelism, cancel)
            }
        };
        if std::env::var_os("LAKESOUL_VECTOR_QUERY_TIMING").is_some() {
            println!(
                "VECTOR_QUERY_KERNEL lazy={} queries={} top_k={} nprobe={} parallelism={} ms={}",
                matches!(self.kind.as_ref(), LoadedShardKind::Lazy(_)),
                queries.len(),
                top_k,
                nprobe,
                parallelism,
                phase.elapsed().as_millis(),
            );
        }
        results
            .into_iter()
            .map(|result| {
                result
                    .map(|hits| hits.into_iter().map(vector_hit).collect())
                    .map_err(|error| {
                        rootcause::report!("native batch search failed: {error}")
                    })
            })
            .collect()
    }

    /// Prepare bounded, position-aligned exclusions without reading a lazy
    /// payload or copying the loaded index. `None` selects the keyed fallback.
    pub fn prepare_exclusions(
        &self,
        excluded: Arc<HashSet<IndexKey>>,
        max_bytes: usize,
    ) -> Option<PreparedShardExclusions> {
        if excluded.is_empty() {
            return None;
        }
        let max_bytes = max_bytes.checked_sub(PreparedShardExclusions::OVERHEAD)?;
        let plan = match self.kind.as_ref() {
            LoadedShardKind::Eager(inner) => PreparedIvfExclusions::for_eager(
                Arc::clone(&inner.index),
                excluded,
                max_bytes,
            ),
            LoadedShardKind::Lazy(inner) => {
                PreparedIvfExclusions::for_lazy(Arc::clone(inner), excluded, max_bytes)
            }
        }?;
        Some(PreparedShardExclusions {
            shard: self.clone(),
            plan,
        })
    }

    /// The cancellation-aware keyed fallback preserves the same eager
    /// single-query FastScan path and probe order as prepared exclusions.
    pub fn search_batch_excluding_controlled(
        &self,
        queries: &[&[f32]],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
        excluded: &HashSet<IndexKey>,
        cancel: Arc<AtomicBool>,
    ) -> IoResult<Vec<Vec<VectorHit>>> {
        let params = SearchParams::new(top_k, nprobe).with_parallelism(parallelism);
        let results = match self.kind.as_ref() {
            LoadedShardKind::Eager(inner) if uses_direct_eager_probe(queries.len()) => {
                vec![
                    inner.index.search_excluding_controlled(
                        queries[0], params, excluded, cancel,
                    ),
                ]
            }
            LoadedShardKind::Eager(inner) => inner
                .index
                .batch_search_excluding_controlled(queries, params, excluded, cancel),
            LoadedShardKind::Lazy(inner) => {
                inner.search_batch_excluding_controlled(queries, params, excluded, cancel)
            }
        };
        collect_exclusion_hits(results)
    }

    /// Search while excluding request-local pending keys before top-k pruning.
    /// The borrowed exclusion set is combined with durable mutation masks and
    /// never changes this shared cached shard.
    pub fn search_batch_excluding(
        &self,
        queries: &[&[f32]],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
        excluded: &HashSet<IndexKey>,
    ) -> IoResult<Vec<Vec<VectorHit>>> {
        if excluded.is_empty() {
            return self.search_batch(queries, top_k, nprobe, parallelism);
        }
        let results = match self.kind.as_ref() {
            LoadedShardKind::Eager(inner) => {
                let params =
                    SearchParams::new(top_k, nprobe).with_parallelism(parallelism);
                if uses_direct_eager_probe(queries.len()) {
                    vec![inner.index.search_excluding(queries[0], params, excluded)]
                } else {
                    inner
                        .index
                        .batch_search_excluding(queries, params, excluded)
                }
            }
            LoadedShardKind::Lazy(inner) => inner.search_batch_excluding(
                queries,
                top_k,
                nprobe,
                parallelism,
                excluded,
            ),
        };
        collect_exclusion_hits(results)
    }

    /// Search several queries against this shard.
    pub fn search_batch(
        &self,
        queries: &[&[f32]],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
    ) -> IoResult<Vec<Vec<VectorHit>>> {
        match self.kind.as_ref() {
            LoadedShardKind::Eager(inner) => {
                let params =
                    SearchParams::new(top_k, nprobe).with_parallelism(parallelism);
                if uses_direct_eager_probe(queries.len()) {
                    let results =
                        inner.index.search(queries[0], params).map_err(|e| {
                            rootcause::report!("vector search failed: {:?}", e)
                        })?;
                    return Ok(vec![results.into_iter().map(vector_hit).collect()]);
                }
                let mut per_query = Vec::with_capacity(queries.len());
                for result in inner.index.batch_search(queries, params) {
                    let results = result.map_err(|e| {
                        rootcause::report!("vector search failed: {:?}", e)
                    })?;
                    per_query
                        .push(results.into_iter().map(vector_hit).collect::<Vec<_>>());
                }
                Ok(per_query)
            }
            LoadedShardKind::Lazy(inner) => {
                let mut per_query = Vec::with_capacity(queries.len());
                for result in inner.search_batch(queries, top_k, nprobe, parallelism) {
                    let results = result.map_err(|e| {
                        rootcause::report!("vector search failed: {:?}", e)
                    })?;
                    per_query
                        .push(results.into_iter().map(vector_hit).collect::<Vec<_>>());
                }
                Ok(per_query)
            }
        }
    }
}

/// Legacy lookup has no store handle and cannot safely prove cache identity.
/// It remains as a compatibility miss; callers that can provide the store
/// should use `cached_typed_shard_for_store`.
pub async fn cached_typed_shard(
    _index_prefix: &str,
    _commit_id: i64,
    _expected_key_kind: u64,
) -> Option<LoadedShard> {
    None
}

pub async fn cached_typed_shard_for_store(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    commit_id: i64,
    expected_key_kind: u64,
) -> Option<LoadedShard> {
    let prefix = index_prefix.trim_end_matches('/');
    if let Some(lazy) = lazy_shard_get(store, prefix, commit_id, expected_key_kind) {
        return Some(LoadedShard::lazy(lazy));
    }
    let namespace = store_cache_namespace(store);
    let entry = cache::get_loaded_scoped::<LoadedVectorShard>(
        IndexKind::Vector,
        prefix,
        &namespace,
        commit_id,
    )
    .await?;
    if entry.key_kind != expected_key_kind {
        return None;
    }
    Some(LoadedShard::eager(entry))
}

/// Load one shard from its typed catalog pieces.
///
/// The caller (the DataFusion layer) already holds the parsed header and
/// segment list from the catalog view; handing them over avoids serializing a
/// thousand segment entries per query and parsing them back.  A cache hit only
/// resolves the cache key, so the handle is cheap to obtain before a batch.
#[allow(clippy::too_many_arguments)]
pub async fn load_typed_shard(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    commit_id: i64,
    version: u64,
    header: &[u8],
    segments: &[SegmentEntry],
    mutation_head: Option<&str>,
    mutation_records: u32,
    expected_key_kind: u64,
) -> IoResult<Option<LoadedShard>> {
    load_typed_shard_impl(
        store,
        index_prefix,
        commit_id,
        version,
        header,
        segments,
        mutation_head,
        mutation_records,
        expected_key_kind,
        None,
        None,
    )
    .await
}

/// Like [`load_typed_shard`], with a borrowed observer of initialization work.
///
/// The observer is called synchronously during loading, including when a timed
/// load is cancelled. It must not block or panic and is never retained by the
/// cache or the returned shard. Coalesced waiters report no initialization work.
#[allow(clippy::too_many_arguments)]
pub async fn load_typed_shard_with_diagnostics(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    commit_id: i64,
    version: u64,
    header: &[u8],
    segments: &[SegmentEntry],
    mutation_head: Option<&str>,
    mutation_records: u32,
    expected_key_kind: u64,
    observer: &(dyn Fn(VectorShardLoadEvent) + Sync),
) -> IoResult<Option<LoadedShard>> {
    load_typed_shard_impl(
        store,
        index_prefix,
        commit_id,
        version,
        header,
        segments,
        mutation_head,
        mutation_records,
        expected_key_kind,
        Some(observer),
        None,
    )
    .await
}

/// Like [`load_typed_shard`], with a query-wide eager/lazy decision.
///
/// `prefer_lazy` is the whole-table decision made by the caller from the total
/// index size and the L1 budget (see `lakesoul_vector::estimate`). It only
/// selects the loading strategy - lazy and eager probe the same clusters and
/// return the same rows - and is ignored when the user forced
/// `LAKESOUL_VECTOR_LAZY_INDEX=0/1`.
#[allow(clippy::too_many_arguments)]
pub async fn load_typed_shard_with_strategy(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    commit_id: i64,
    version: u64,
    header: &[u8],
    segments: &[SegmentEntry],
    mutation_head: Option<&str>,
    mutation_records: u32,
    expected_key_kind: u64,
    prefer_lazy: Option<bool>,
) -> IoResult<Option<LoadedShard>> {
    load_typed_shard_impl(
        store,
        index_prefix,
        commit_id,
        version,
        header,
        segments,
        mutation_head,
        mutation_records,
        expected_key_kind,
        None,
        prefer_lazy,
    )
    .await
}

/// Like [`load_typed_shard_with_diagnostics`], with a query-wide strategy.
#[allow(clippy::too_many_arguments)]
pub async fn load_typed_shard_with_diagnostics_and_strategy(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    commit_id: i64,
    version: u64,
    header: &[u8],
    segments: &[SegmentEntry],
    mutation_head: Option<&str>,
    mutation_records: u32,
    expected_key_kind: u64,
    observer: &(dyn Fn(VectorShardLoadEvent) + Sync),
    prefer_lazy: Option<bool>,
) -> IoResult<Option<LoadedShard>> {
    load_typed_shard_impl(
        store,
        index_prefix,
        commit_id,
        version,
        header,
        segments,
        mutation_head,
        mutation_records,
        expected_key_kind,
        Some(observer),
        prefer_lazy,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn load_typed_shard_impl(
    store: &Arc<dyn ObjectStore>,
    index_prefix: &str,
    commit_id: i64,
    version: u64,
    header: &[u8],
    segments: &[SegmentEntry],
    mutation_head: Option<&str>,
    mutation_records: u32,
    expected_key_kind: u64,
    observer: Option<ShardLoadObserver<'_>>,
    _prefer_lazy: Option<bool>,
) -> IoResult<Option<LoadedShard>> {
    let header = match IndexHeader::deserialize(header) {
        Ok(header) => header,
        Err(e) => {
            warn!(
                "vector index at '{}' has an unreadable header ({}); scanning \
                 without the index",
                index_prefix, e
            );
            return Ok(None);
        }
    };
    let use_lazy = match lakesoul_vector::cache_config::config().lazy_mode() {
        lakesoul_vector::LazyMode::Always => true,
        lakesoul_vector::LazyMode::Never => false,
        lakesoul_vector::LazyMode::Auto => true,
    };
    if use_lazy
        && let Some(lazy) = load_lazy_shard(
            store,
            index_prefix,
            commit_id,
            version,
            &header,
            segments,
            mutation_head,
            mutation_records,
            expected_key_kind,
            observer,
        )
        .await?
    {
        return Ok(Some(LoadedShard::lazy(lazy)));
    }
    let Some(inner) = load_shard(
        store,
        index_prefix,
        commit_id,
        version,
        &header,
        segments,
        mutation_head,
        mutation_records,
        expected_key_kind,
        observer,
    )
    .await?
    else {
        return Ok(None);
    };
    Ok(Some(LoadedShard::eager(inner)))
}

/// Select one shard without letting an explicit identity fall back to a
/// physical file parent. A missing canonical commit is a normal scan fallback.
fn matching_shard<'a>(
    file_paths: &[String],
    vector_column: &str,
    table_prefix: &str,
    resolved_shards: &'a [ResolvedIndex],
    identity: Option<&VectorShardIdentity>,
) -> IoResult<Option<&'a ResolvedIndex>> {
    let mut expected = match identity {
        Some(identity) => {
            // Both index layouts exist for partitioned tables: the canonical
            // catalog layout and the file-derived one where the index sits
            // inside the partition directory. The caller resolved one of
            // them; accept either here.
            let mut prefixes = vec![identity.prefix_for_column(vector_column)?];
            if let Ok(legacy) = identity.legacy_prefix_for_column(vector_column)
                && legacy != prefixes[0]
            {
                prefixes.push(legacy);
            }
            prefixes
        }
        None => {
            let prefixes = derive_index_prefixes(
                file_paths,
                table_prefix,
                IndexKind::Vector,
                vector_column,
            );
            let Some((prefix, _bucket_id)) = prefixes.first() else {
                return Ok(None);
            };
            vec![prefix.clone()]
        }
    };
    for prefix in expected.iter_mut() {
        let trimmed = prefix.trim_end_matches('/').to_string();
        *prefix = trimmed;
    }
    Ok(resolved_shards.iter().find(|shard| {
        shard.is_kind(IndexKind::Vector)
            && expected
                .iter()
                .any(|prefix| shard.index_prefix.trim_end_matches('/') == prefix.as_str())
    }))
}

fn configured_shard_identity(
    config: &LakeSoulIOConfig,
) -> IoResult<Option<VectorShardIdentity>> {
    // Identity is per reader, so only an explicit option may select a shard.
    config
        .options()
        .get(OPTION_KEY_VECTOR_SHARD_IDENTITY)
        .map(|value| {
            serde_json::from_str(value).map_err(|error| {
                rootcause::report!("invalid vector search shard identity: {}", error)
            })
        })
        .transpose()
}

/// Search the vector index matching a single bucket's files.
///
/// One LakeSoulReader processes files from exactly one hash bucket, so the
/// first derived prefix selects the shard to search. `resolved_shards`
/// carries the commits resolved by the caller; a missing shard returns `None`
/// so the caller can scan normally.
#[allow(clippy::too_many_arguments)]
pub async fn search_matching_shards(
    store: &Arc<dyn ObjectStore>,
    file_paths: &[String],
    vector_column: &str,
    prefix: &str,
    range_partitions: &[String],
    query: &[f32],
    top_k: usize,
    nprobe: usize,
    parallelism: usize,
    metric: Metric,
    resolved_shards: &[ResolvedIndex],
    expected_key_kind: u64,
    primary_keys: &[String],
    object_store_options: &SecretMap,
) -> IoResult<Option<Vec<VectorHit>>> {
    // The index header is the authoritative metric (the caller's `metric` only
    // selects the shard).
    let _ = (range_partitions, metric);
    let Some(resolved) =
        matching_shard(file_paths, vector_column, prefix, resolved_shards, None)?
    else {
        return Ok(None);
    };
    search_matching_shard(
        store,
        resolved,
        file_paths,
        vector_column,
        query,
        top_k,
        nprobe,
        parallelism,
        expected_key_kind,
        primary_keys,
        object_store_options,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn search_matching_shard(
    store: &Arc<dyn ObjectStore>,
    resolved: &ResolvedIndex,
    file_paths: &[String],
    vector_column: &str,
    query: &[f32],
    top_k: usize,
    nprobe: usize,
    parallelism: usize,
    expected_key_kind: u64,
    primary_keys: &[String],
    object_store_options: &SecretMap,
) -> IoResult<Option<Vec<VectorHit>>> {
    let t_load = std::time::Instant::now();
    let load_profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
    let Some((entry, segments)) =
        load_resolved_shard_with_segments(store, resolved, expected_key_kind).await?
    else {
        return Ok(None);
    };
    let load_ms = t_load.elapsed().as_secs_f64() * 1000.0;
    let t_search = std::time::Instant::now();
    let mut hits = search_loaded_index(
        &entry.index,
        &resolved.index_prefix,
        query,
        top_k,
        nprobe,
        parallelism,
    )?;
    if load_profile {
        let (ch, cm, cl, resident, max) = lakesoul_vector::cluster_cache_stats();
        eprintln!(
            "[cluster-cache] hits={} misses={} loads={} resident={} max={}",
            ch, cm, cl, resident, max
        );
        eprintln!(
            "[vector-profile] prefix={} load_ms={:.1} search_ms={:.1} nprobe={} hits={}",
            resolved.index_prefix,
            load_ms,
            t_search.elapsed().as_secs_f64() * 1000.0,
            nprobe,
            hits.len()
        );
    }

    // Coverage is derived from the caller's commit descriptor, not the shared
    // loaded-index cache. A cache hit may have been populated by a reader with
    // an older representation that omitted commit-level coverage; that must
    // not suppress exact scoring of this request's uncovered files.
    let covered = CoveredFiles::from_segments(&segments);
    let pending = covered.pending(file_paths);
    if !pending.is_empty() {
        let Some(tail) = uncovered_file_candidates(
            &pending,
            primary_keys,
            vector_column,
            query,
            entry.dim,
            entry.metric,
            top_k,
            object_store_options,
            expected_key_kind,
        )
        .await?
        else {
            return Ok(None);
        };
        info!(
            "Vector search at '{}': {} file(s) are not covered by the index; \
             scored them exactly",
            resolved.index_prefix,
            pending.len()
        );
        hits.extend(tail);
    }
    Ok(Some(hits))
}

/// The subset of `files` that carries `column` in its own schema.
///
/// A commit may write a file without the indexed column (a sparse update);
/// such a file has no vectors to index or score, and the index build skips it
/// the same way.  Inference is metadata-only.
async fn files_with_column(
    files: &[String],
    column: &str,
    object_store_options: &HashMap<String, String>,
) -> Vec<String> {
    let mut with_column = Vec::new();
    for file in files {
        let config = crate::index::reader::shard_reader_config_builder(
            std::slice::from_ref(file),
            &[],
            object_store_options,
            None,
        )
        .set_inferring_schema(true)
        .build();
        let Ok(session) = crate::session::LakeSoulIOSession::try_new(config) else {
            debug!("skipping '{}': cannot open it to infer its schema", file);
            continue;
        };
        match session.get_table_schema().await {
            Ok(schema) if schema.file_schema().field_with_name(column).is_ok() => {
                with_column.push(file.clone());
            }
            Ok(_) => {
                debug!("skipping '{}': it does not carry '{}'", file, column);
            }
            Err(error) => {
                warn!("skipping '{}': schema inference failed: {}", file, error);
            }
        }
    }
    with_column
}

/// Exact candidates from the files an index commit does not cover.
///
/// The rows are scored with the index's own score convention (squared L2
/// distance for `L2`, the dot product for `IP`: larger is better), so the
/// caller can merge them with the index's hits and convert the union once.
#[allow(clippy::too_many_arguments)]
async fn uncovered_file_candidates(
    files: &[String],
    primary_keys: &[String],
    vector_column: &str,
    query: &[f32],
    dim: usize,
    metric: Metric,
    top_k: usize,
    object_store_options: &SecretMap,
    expected_key_kind: u64,
) -> IoResult<Option<Vec<VectorHit>>> {
    let projection = vec![vector_column.to_string()];
    let options: HashMap<String, String> = object_store_options.clone().into();
    // A sparse write (a commit that does not carry the vector column) has no
    // vectors to score and must not be read: the projection would fail on it.
    let files = files_with_column(files, vector_column, &options).await;
    if files.is_empty() {
        return Ok(Some(Vec::new()));
    }
    // Boxed to break the async call graph cycle: `read_shard_batches` drives a
    // `LakeSoulReader`, which itself runs a vector search when its options
    // select one (never for the plain read configured here, but the compiler
    // sees the cycle).
    let batches = Box::pin(read_shard_batches(
        &files,
        primary_keys,
        &projection,
        &options,
        None,
    ))
    .await?;
    let Some(schema) = batches.first().map(|batch| batch.schema()) else {
        return Ok(Some(Vec::new()));
    };
    let codec = KeyCodec::new(KeyLayout::from_schema(schema.as_ref(), primary_keys)?)?;
    if codec.kind_hash() != expected_key_kind {
        warn!(
            "uncovered files encode keys as {:#x} but the table uses {:#x}; \
             scanning without index narrowing",
            codec.kind_hash(),
            expected_key_kind
        );
        return Ok(None);
    }

    let mut hits: Vec<VectorHit> = Vec::new();
    for batch in &batches {
        let extracted = extract_vector_batch(batch, &codec, vector_column, dim)?;
        for (index, key) in extracted.ids.iter().enumerate() {
            let stored = &extracted.vectors[index * dim..(index + 1) * dim];
            let score = match metric {
                Metric::L2 => l2_distance_sqr(query, stored),
                // The IP resolver reports `dot - 1` as its raw score (larger
                // is closer).  Convert the exact inner product into that same
                // convention, otherwise exact rows outrank every indexed row
                // once the two hit lists are merged.
                Metric::InnerProduct => {
                    lakesoul_vector::rabitq::ip_index_score(dot(query, stored))
                }
            };
            hits.push(VectorHit {
                key: key.clone(),
                score,
                // The caller keeps the newest entry per key, and these rows
                // come from files newer than the whole index commit.
                version: u32::MAX,
                birth_version: u64::MAX,
            });
        }
    }
    // The same per-bucket budget the index search uses.  Keep the best
    // entries: the smaller squared distance for L2, the larger dot for IP.
    match metric {
        Metric::L2 => hits.sort_by(|left, right| left.score.total_cmp(&right.score)),
        Metric::InnerProduct => {
            hits.sort_by(|left, right| right.score.total_cmp(&left.score))
        }
    }
    hits.truncate(top_k);
    Ok(Some(hits))
}

/// Run the vector search selected by a parsed [`SearchRequest`].
///
/// Returns the hits together with the metric of the resolved index header:
/// the header is authoritative, while the request's `metric` option is only a
/// display/behaviour selector and may be missing for tables built with `IP`.
pub async fn search_request(
    config: &LakeSoulIOConfig,
    store: &Arc<dyn ObjectStore>,
    request: &SearchRequest,
    table_prefix: &str,
    expected_key_kind: u64,
) -> IoResult<Option<(Vec<VectorHit>, Metric)>> {
    let nprobe: usize = config
        .option(&option_key(request.kind, "nprobe"))
        .and_then(|s| s.parse().ok())
        .unwrap_or(64);
    let parallelism: usize = config
        .option(&option_key(request.kind, "parallelism"))
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let requested_metric = match config
        .option(&option_key(request.kind, "metric"))
        .map(|s| s.to_uppercase())
        .unwrap_or_else(|| "L2".to_string())
        .as_str()
    {
        "IP" | "INNERPRODUCT" => Metric::InnerProduct,
        _ => Metric::L2,
    };
    let query = parse_query_vector(&request.query, None)?;
    let identity = configured_shard_identity(config)?;
    let Some(resolved) = matching_shard(
        config.files_slice(),
        &request.column,
        table_prefix,
        config.resolved_index_shards_slice(),
        identity.as_ref(),
    )?
    else {
        return Ok(None);
    };
    let metric = IndexHeader::deserialize(&resolved.header)
        .map(|header| header.metric)
        .unwrap_or(requested_metric);
    let hits = search_matching_shard(
        store,
        resolved,
        config.files_slice(),
        &request.column,
        &query,
        request.top_k,
        nprobe,
        parallelism,
        expected_key_kind,
        config.primary_keys_slice(),
        config.object_store_options(),
    )
    .await?;
    Ok(hits.map(|hits| (hits, metric)))
}

fn search_loaded_index(
    index: &IvfRabitqIndex,
    prefix: &str,
    query: &[f32],
    top_k: usize,
    nprobe: usize,
    parallelism: usize,
) -> IoResult<Vec<VectorHit>> {
    let params = SearchParams::new(top_k, nprobe).with_parallelism(parallelism);
    let profile = std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok();
    let (results, diagnostics) = if profile {
        index.search_with_diagnostics(query, params).map_err(|e| {
            rootcause::report!("vector search failed at '{}': {:?}", prefix, e)
        })?
    } else {
        (
            index.search(query, params).map_err(|e| {
                rootcause::report!("vector search failed at '{}': {:?}", prefix, e)
            })?,
            Default::default(),
        )
    };
    if profile {
        debug!(
            vectors = diagnostics.vectors_scanned,
            extended = diagnostics.extended_evaluations,
            fastscan_ms = diagnostics.fastscan_ns as f64 / 1e6,
            scalar_ms = diagnostics.scalar_ns as f64 / 1e6,
            hits = results.len(),
            "vector ann profile"
        );
    }
    let hits: Vec<VectorHit> = results.into_iter().map(vector_hit).collect();
    info!(
        "Vector search at '{}': {} results (nprobe={})",
        prefix,
        hits.len(),
        nprobe
    );
    Ok(hits)
}

pub fn parse_query_vector(s: &str, expected_dim: Option<usize>) -> IoResult<Vec<f32>> {
    let vec: Vec<f32> = s
        .split(',')
        .map(|p| p.trim().parse::<f32>())
        .collect::<Result<_, _>>()
        .map_err(|e| rootcause::report!("invalid vector search query: {}", e))?;
    if let Some(dim) = expected_dim
        && vec.len() != dim
    {
        return Err(rootcause::report!(
            "query vector dimension mismatch: expected {}, got {}",
            dim,
            vec.len()
        ));
    }
    Ok(vec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lakesoul_vector::{IdAndVecBatch, IvfRabitqBuilder, RotatorType};
    use object_store::memory::InMemory;

    fn resolved_at(prefix: String) -> ResolvedIndex {
        ResolvedIndex {
            kind: IndexKind::Vector,
            index_prefix: prefix,
            commit_id: 1,
            generation: 1,
            version: 1,
            header: Vec::new(),
            segments: serde_json::json!([]),
            mutation_head: None,
            mutation_records: 0,
        }
    }

    #[test]
    fn matching_shard_accepts_canonical_and_file_derived_partition_layouts() {
        let identity = VectorShardIdentity {
            table_root: "file:///tmp/tbl".into(),
            partition_desc: "grp=a".into(),
            bucket_id: 2,
        };
        let files = vec!["file:///tmp/tbl/grp=a/part-0_0.vortex".to_string()];
        let canonical = identity.prefix_for_column("vec").unwrap();
        let legacy = identity.legacy_prefix_for_column("vec").unwrap();
        assert_eq!(canonical, "/tmp/tbl/_vector_index/vec/grp=a/2");
        assert_eq!(legacy, "/tmp/tbl/grp=a/_vector_index/vec/-5/2");
        // Catalog-canonical shard.
        let shards = vec![resolved_at(canonical)];
        assert!(
            matching_shard(&files, "vec", "/tmp/tbl", &shards, Some(&identity))
                .unwrap()
                .is_some()
        );
        // File-derived (Python maintenance / inline auto-build) layout.
        let shards = vec![resolved_at(legacy)];
        assert!(
            matching_shard(&files, "vec", "/tmp/tbl", &shards, Some(&identity))
                .unwrap()
                .is_some()
        );
        // Another partition's shard must not match.
        let shards = vec![resolved_at("/tmp/tbl/_vector_index/vec/grp=b/2".into())];
        assert!(
            matching_shard(&files, "vec", "/tmp/tbl", &shards, Some(&identity))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn logical_identity_selects_the_exact_column_and_bucket() {
        let identity = VectorShardIdentity {
            table_root: "s3://bucket/table".into(),
            partition_desc: "p=compactdir1,q=a%2Cb".into(),
            bucket_id: 7,
        };
        let files = vec![
            "s3://bucket/table/compactdir9/p=wrong/part-a_7.vortex".into(),
            "s3://bucket/table/compactdir10/p=wrong/part-b_7.vortex".into(),
        ];
        let canonical = identity.prefix_for_column("vec").unwrap();
        assert_eq!(canonical, "table/_vector_index/vec/p=compactdir1/q=a%2Cb/7");
        let legacy_prefix = derive_index_prefixes(
            &files,
            "s3://bucket/table/compactdir9/p=wrong",
            IndexKind::Vector,
            "vec",
        )[0]
        .0
        .clone();
        let shards = vec![
            resolved_at(legacy_prefix.clone()),
            resolved_at(identity.prefix_for_column("other").unwrap()),
            resolved_at(format!("{canonical}/")),
        ];
        assert_eq!(
            matching_shard(&files, "vec", "ignored", &shards, Some(&identity))
                .unwrap()
                .unwrap()
                .index_prefix,
            format!("{canonical}/")
        );
        assert!(
            matching_shard(&files, "missing", "ignored", &shards, Some(&identity))
                .unwrap()
                .is_none()
        );
        assert!(
            matching_shard(&files, "vec", "ignored", &shards[..2], Some(&identity))
                .unwrap()
                .is_none()
        );
        assert_eq!(
            matching_shard(
                &files,
                "vec",
                "s3://bucket/table/compactdir9/p=wrong",
                &shards,
                None
            )
            .unwrap()
            .unwrap()
            .index_prefix,
            legacy_prefix
        );
    }

    #[test]
    fn shard_identity_is_an_explicit_json_reader_option() {
        let identity = VectorShardIdentity {
            table_root: "file:///tmp/table".into(),
            partition_desc: "-5".into(),
            bucket_id: 3,
        };
        let config = crate::config::LakeSoulIOConfigBuilder::new()
            .with_option(
                OPTION_KEY_VECTOR_SHARD_IDENTITY,
                serde_json::to_string(&identity).unwrap(),
            )
            .build();
        assert_eq!(
            configured_shard_identity(&config).unwrap(),
            Some(identity.clone())
        );
        assert_eq!(
            identity.prefix_for_column("vec").unwrap(),
            "/tmp/table/_vector_index/vec/-5/3"
        );
        let absent = crate::config::LakeSoulIOConfigBuilder::new().build();
        assert_eq!(configured_shard_identity(&absent).unwrap(), None);
        let invalid = crate::config::LakeSoulIOConfigBuilder::new()
            .with_option(OPTION_KEY_VECTOR_SHARD_IDENTITY, "not json")
            .build();
        assert!(configured_shard_identity(&invalid).is_err());
    }

    fn segment(files: &[&str]) -> SegmentEntry {
        SegmentEntry {
            cluster_id: 0,
            segment_version: 0,
            segment_filename: "cluster.seg".into(),
            num_vectors: 1,
            file_size: 1,
            data_files: files.iter().map(|file| (*file).to_owned()).collect(),
            birth_version: 1,
        }
    }

    #[test]
    fn request_coverage_preserves_pending_file_contract() {
        let segments = vec![
            segment(&["s3://bucket/old/a.vortex", "file:///old/b.vortex"]),
            segment(&["a.vortex"]),
        ];
        let active = [
            "file:///new/b.vortex",
            "new/c.vortex",
            "a.vortex",
            "new/c.vortex",
        ]
        .map(str::to_owned);
        let covered = CoveredFiles::from_segments(&segments);
        let references: Vec<_> = segments
            .iter()
            .flat_map(|entry| entry.data_files.iter().map(String::as_str))
            .collect();
        assert_eq!(covered.names.len(), 2);
        assert_eq!(
            covered.pending(&active),
            lakesoul_common::index::pending_files(&active, &references)
        );
        assert_eq!(
            covered.pending(&active),
            vec!["new/c.vortex", "new/c.vortex"]
        );
        assert!(CoveredFiles::default().pending(&active).is_empty());
    }

    async fn fixture() -> (Arc<dyn ObjectStore>, ResolvedIndex) {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = format!("vector-cache-test/{}", uuid::Uuid::new_v4());
        let resolved = fixture_at(&store, prefix, 0).await;
        (store, resolved)
    }

    async fn fixture_at(
        store: &Arc<dyn ObjectStore>,
        prefix: String,
        first_key: u64,
    ) -> ResolvedIndex {
        let batch = IdAndVecBatch {
            ids: (first_key..first_key + 64)
                .map(|id| IndexKey::new(id.to_le_bytes()))
                .collect(),
            vectors: (0..64)
                .flat_map(|id| [id as f32, (id % 7) as f32])
                .collect(),
        };
        let mut builder = IvfRabitqBuilder::new(
            2,
            2,
            7,
            Metric::L2,
            RotatorType::FhtKacRotator,
            42,
            false,
            7,
        );
        builder.insert_batch(batch.clone()).unwrap();
        let index = builder
            .build(|| futures::stream::iter(vec![batch.clone()]))
            .await
            .unwrap();
        let istore = IndexStore::new(store.clone(), prefix.clone());
        let (header, mut segments) = index.write_base_segments(&istore).await.unwrap();
        for entry in &mut segments {
            entry.birth_version = 1;
            entry.data_files = vec!["base.vortex".into()];
        }
        ResolvedIndex {
            kind: IndexKind::Vector,
            index_prefix: prefix,
            commit_id: 1,
            generation: 1,
            version: 1,
            header: header.serialize(),
            segments: serde_json::to_value(segments).unwrap(),
            mutation_head: None,
            mutation_records: 0,
        }
    }

    async fn eager_test_shard(
        store: &Arc<dyn ObjectStore>,
        resolved: &ResolvedIndex,
        observer: Option<ShardLoadObserver<'_>>,
    ) -> IoResult<Option<Arc<LoadedVectorShard>>> {
        let header = IndexHeader::deserialize(&resolved.header).unwrap();
        let segments = resolved.segments_as::<SegmentEntry>().unwrap();
        load_shard(
            store,
            &resolved.index_prefix,
            resolved.commit_id,
            resolved.version,
            &header,
            &segments,
            resolved.mutation_head.as_deref(),
            resolved.mutation_records,
            7,
            observer,
        )
        .await
    }

    async fn add_test_mutation(
        store: &Arc<dyn ObjectStore>,
        resolved: &mut ResolvedIndex,
    ) {
        use lakesoul_vector::rabitq::mutation::{MutationBatch, write_delta};

        resolved.commit_id += 1;
        resolved.version += 1;
        resolved.mutation_head = Some("delete-first.delta".into());
        resolved.mutation_records = 1;
        let istore = IndexStore::new(store.clone(), resolved.index_prefix.clone());
        write_delta(
            &istore,
            "delete-first.delta",
            &MutationBatch::new(resolved.version, None, vec![IndexKey::new([0; 8])]),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn shard_load_observer_counts_eager_work_not_hits_and_preserves_results() {
        use VectorShardLoadEvent::*;

        let (store, mut resolved) = fixture().await;
        add_test_mutation(&store, &mut resolved).await;
        let events = std::sync::Mutex::new(Vec::new());
        let observe = |event| events.lock().unwrap().push(event);
        let observed = eager_test_shard(&store, &resolved, Some(&observe))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            events.lock().unwrap().as_slice(),
            [EagerLoaderStarted, MutationLoad(mutation), EagerSegmentLoadAndAssembly(eager)]
                if !mutation.is_zero() && !eager.is_zero()
        ));
        events.lock().unwrap().clear();
        let warm = eager_test_shard(&store, &resolved, Some(&observe))
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&observed, &warm));
        assert!(events.lock().unwrap().is_empty());

        // A fresh CID with identical segments and mutation head exercises the
        // unobserved cold loader, not just another return of the same Arc.
        resolved.commit_id += 1;
        resolved.version += 1;
        let unobserved = load_resolved_shard(&store, &resolved, 7)
            .await
            .unwrap()
            .unwrap();
        assert!(!Arc::ptr_eq(&observed, &unobserved));
        let signature = |shard: Arc<LoadedVectorShard>| {
            LoadedShard::eager(shard)
                .search_batch(&[&[0.0, 0.0]], 64, 2, 1)
                .unwrap()
                .into_iter()
                .flatten()
                .map(|hit| (hit.key, hit.score.to_bits(), hit.version, hit.birth_version))
                .collect::<Vec<_>>()
        };
        let observed_hits = signature(observed);
        assert_eq!(observed_hits.len(), 63);
        assert_eq!(observed_hits, signature(unobserved));

        resolved.commit_id += 1;
        resolved.mutation_head = Some("missing.delta".into());
        assert!(
            eager_test_shard(&store, &resolved, Some(&observe))
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            events.lock().unwrap().as_slice(),
            [EagerLoaderStarted, MutationLoad(_)]
        ));
    }

    #[tokio::test]
    async fn shard_load_observer_keeps_lazy_open_separate_from_eager_loading() {
        let (store, resolved) = fixture().await;
        let header = IndexHeader::deserialize(&resolved.header).unwrap();
        let segments = resolved.segments_as::<SegmentEntry>().unwrap();
        let events = std::sync::Mutex::new(Vec::new());
        let observe = |event| events.lock().unwrap().push(event);
        for _ in 0..2 {
            assert!(
                load_lazy_shard(
                    &store,
                    &resolved.index_prefix,
                    resolved.commit_id,
                    resolved.version,
                    &header,
                    &segments,
                    None,
                    0,
                    7,
                    Some(&observe),
                )
                .await
                .unwrap()
                .is_some()
            );
        }
        assert!(matches!(
            events.lock().unwrap().as_slice(),
            [VectorShardLoadEvent::LazyLoaderStarted]
        ));
    }

    #[tokio::test]
    async fn shard_load_observer_counts_the_cache_owner_and_times_cancelled_mutation() {
        use VectorShardLoadEvent::*;
        use object_store::{ObjectStoreExt, limit::LimitStore};

        let store: Arc<dyn ObjectStore> = Arc::new(LimitStore::new(InMemory::new(), 1));
        let prefix = format!("observed-flight/{}", uuid::Uuid::new_v4());
        let mut resolved = fixture_at(&store, prefix.clone(), 0).await;
        add_test_mutation(&store, &mut resolved).await;
        let istore = IndexStore::new(store.clone(), prefix);
        // Hold the only permit (the in-memory GET body is a stream) so the
        // initializer can enter mutation loading but cannot finish it yet.
        let blocker = store
            .get(&istore.full_path("delete-first.delta"))
            .await
            .unwrap();
        let started = tokio::sync::Notify::new();
        let owner_events = std::sync::Mutex::new(Vec::new());
        let observe_owner = |event| {
            owner_events.lock().unwrap().push(event);
            if matches!(event, EagerLoaderStarted) {
                started.notify_one();
            }
        };
        let mut abandoned =
            Box::pin(eager_test_shard(&store, &resolved, Some(&observe_owner)));
        tokio::select! {
            _ = started.notified() => {},
            _ = &mut abandoned => panic!("held permit must block mutation loading"),
        }
        drop(abandoned);
        assert!(matches!(
            owner_events.lock().unwrap().as_slice(),
            [EagerLoaderStarted, MutationLoad(_)]
        ));
        owner_events.lock().unwrap().clear();

        let mut owner =
            Box::pin(eager_test_shard(&store, &resolved, Some(&observe_owner)));
        tokio::select! {
            _ = started.notified() => {},
            _ = &mut owner => panic!("held permit must block mutation loading"),
        }
        let observe_waiter =
            |_| panic!("a coalesced waiter did not initialize the shard");
        let mut waiter =
            Box::pin(eager_test_shard(&store, &resolved, Some(&observe_waiter)));
        assert!(futures::poll!(waiter.as_mut()).is_pending());
        drop(blocker);
        let (owner, waiter) = tokio::join!(owner, waiter);
        assert!(Arc::ptr_eq(
            &owner.unwrap().unwrap(),
            &waiter.unwrap().unwrap()
        ));
        assert!(matches!(
            owner_events.lock().unwrap().as_slice(),
            [
                EagerLoaderStarted,
                MutationLoad(_),
                EagerSegmentLoadAndAssembly(_)
            ]
        ));
    }

    #[tokio::test]
    async fn request_coverage_is_independent_of_cached_payload_load_order() {
        let (store, mut resolved_without_coverage) = fixture().await;
        let mut covered_segments: Vec<SegmentEntry> =
            resolved_without_coverage.segments_as().unwrap();
        for segment in &mut covered_segments {
            segment.data_files.clear();
        }
        resolved_without_coverage.segments =
            serde_json::to_value(&covered_segments).unwrap();

        // Prime the shared payload cache through a compatibility caller that
        // does not have the shard's source coverage.
        let primed = load_resolved_shard(&store, &resolved_without_coverage, 7)
            .await
            .unwrap()
            .unwrap();
        let legacy_segments: Vec<SegmentEntry> =
            resolved_without_coverage.segments_as().unwrap();
        assert!(
            CoveredFiles::from_segments(&legacy_segments)
                .pending(&["base.vortex".into(), "new.vortex".into()])
                .is_empty()
        );

        // The DataFusion/Python bridge carries the current commit's coverage
        // on one transient descriptor. It must still be observed even when
        // another reader loaded the same commit first.
        let mut resolved_with_coverage = resolved_without_coverage.clone();
        let mut segments: Vec<SegmentEntry> =
            resolved_with_coverage.segments_as().unwrap();
        segments[0].data_files.push("base.vortex".into());
        resolved_with_coverage.segments = serde_json::to_value(&segments).unwrap();
        let (cached, current_segments) =
            load_resolved_shard_with_segments(&store, &resolved_with_coverage, 7)
                .await
                .unwrap()
                .unwrap();
        assert!(Arc::ptr_eq(&primed, &cached));
        assert!(
            load_resolved_shard(&store, &resolved_with_coverage, 8)
                .await
                .unwrap()
                .is_none(),
            "cache hits must still validate the requested key layout"
        );
        assert_eq!(
            CoveredFiles::from_segments(&current_segments)
                .pending(&["base.vortex".into(), "new.vortex".into()]),
            vec!["new.vortex"]
        );
        assert!(
            CoveredFiles::from_segments(&current_segments)
                .pending(&["base.vortex".into()])
                .is_empty()
        );

        // Reverse the order: priming with coverage first cannot make a later
        // request use stale coverage from the cached decoded payload either.
        let (reverse_store, mut reverse_without_coverage) = fixture().await;
        let mut reverse_segments: Vec<SegmentEntry> =
            reverse_without_coverage.segments_as().unwrap();
        for segment in &mut reverse_segments {
            segment.data_files.clear();
        }
        reverse_without_coverage.segments =
            serde_json::to_value(&reverse_segments).unwrap();
        let mut reverse_with_coverage = reverse_without_coverage.clone();
        let mut reverse_segments: Vec<SegmentEntry> =
            reverse_with_coverage.segments_as().unwrap();
        reverse_segments[0].data_files.push("base.vortex".into());
        reverse_with_coverage.segments = serde_json::to_value(&reverse_segments).unwrap();
        let (coverage_primed, _) =
            load_resolved_shard_with_segments(&reverse_store, &reverse_with_coverage, 7)
                .await
                .unwrap()
                .unwrap();
        let (coverage_reused, current_segments) =
            load_resolved_shard_with_segments(&reverse_store, &reverse_with_coverage, 7)
                .await
                .unwrap()
                .unwrap();
        assert!(Arc::ptr_eq(&coverage_primed, &coverage_reused));
        assert_eq!(
            CoveredFiles::from_segments(&current_segments)
                .pending(&["base.vortex".into(), "new.vortex".into()]),
            vec!["new.vortex"]
        );
        let (_, missing_coverage_segments) = load_resolved_shard_with_segments(
            &reverse_store,
            &reverse_without_coverage,
            7,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            CoveredFiles::from_segments(&missing_coverage_segments)
                .pending(&["base.vortex".into(), "new.vortex".into()])
                .is_empty()
        );
    }

    #[tokio::test]
    async fn corrupt_mutation_never_reuses_the_previous_commit() {
        let (store, mut resolved) = fixture().await;
        let loaded = load_resolved_shard(&store, &resolved, 7)
            .await
            .unwrap()
            .unwrap();
        resolved.commit_id += 1;
        resolved.version += 1;
        resolved.mutation_head = Some("missing.delta".into());
        resolved.mutation_records = 1;
        assert!(
            load_resolved_shard(&store, &resolved, 7)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !cache::is_loaded_scoped(
                IndexKind::Vector,
                &resolved.index_prefix,
                &store_cache_namespace(&store),
                resolved.commit_id,
            )
            .await
        );
        assert_eq!(loaded.commit_id, 1);
    }

    #[tokio::test]
    async fn batch_search_matches_single_query_results() {
        let (store, resolved) = fixture().await;
        let queries: Vec<Vec<f32>> = vec![
            vec![0.0, 0.0],
            vec![63.0, 0.0],
            vec![12.5, 3.5],
            vec![-4.0, 6.0],
        ];
        let batch = search_resolved_shard_batch(&store, &resolved, &queries, 5, 2, 1, 7)
            .await
            .unwrap()
            .expect("batch search");
        assert_eq!(batch.len(), queries.len());
        let keyed =
            |hits: &[VectorHit]| -> Vec<(lakesoul_vector::IndexKey, u32, u32, u64)> {
                hits.iter()
                    .map(|hit| {
                        (
                            hit.key.clone(),
                            hit.score.to_bits(),
                            hit.version,
                            hit.birth_version,
                        )
                    })
                    .collect()
            };
        for (query, batched) in queries.iter().zip(&batch) {
            let single = search_resolved_shard(&store, &resolved, query, 5, 2, 1, 7)
                .await
                .unwrap()
                .expect("single search");
            assert_eq!(
                keyed(batched),
                keyed(&single),
                "batched and single query disagree for {query:?}"
            );
        }
        // A shard whose key layout does not match stays a caller-visible `None`.
        assert!(
            search_resolved_shard_batch(&store, &resolved, &queries, 5, 2, 1, 8)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prepared_exclusions_are_bound_to_store_commit_and_tail_keys() {
        async fn load(
            store: &Arc<dyn ObjectStore>,
            resolved: &ResolvedIndex,
            lazy: bool,
        ) -> LoadedShard {
            if lazy {
                let header = IndexHeader::deserialize(&resolved.header).unwrap();
                let segments = resolved.segments_as::<SegmentEntry>().unwrap();
                LoadedShard::lazy(Arc::new(
                    LazyIvfIndex::open(
                        Arc::clone(store),
                        &resolved.index_prefix,
                        resolved.commit_id,
                        &header,
                        &segments,
                        None,
                    )
                    .await
                    .unwrap(),
                ))
            } else {
                LoadedShard::eager(
                    load_resolved_shard(store, resolved, 7)
                        .await
                        .unwrap()
                        .unwrap(),
                )
            }
        }

        let (store, first) = fixture().await;
        let other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let other_view = fixture_at(&other, first.index_prefix.clone(), 100).await;
        let mut next = fixture_at(&store, first.index_prefix.clone(), 200).await;
        next.commit_id += 1;
        next.version += 1;
        let a = [12.5, 3.5];
        let b = [63.0, 0.0];
        let queries = [a.as_slice(), b.as_slice()];
        let signatures = |hits: &[Vec<VectorHit>]| {
            hits.iter()
                .map(|hits| {
                    hits.iter()
                        .map(|hit| {
                            (
                                hit.key.clone(),
                                hit.score.to_bits(),
                                hit.version,
                                hit.birth_version,
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        let stop = || Arc::new(AtomicBool::new(false));
        for lazy in [false, true] {
            let sources = [
                (load(&store, &first, lazy).await, 0u64),
                (load(&other, &other_view, lazy).await, 100),
                (load(&store, &next, lazy).await, 200),
            ];
            let keys = Arc::new(
                (0u64..32)
                    .map(|id| IndexKey::new(id.to_le_bytes()))
                    .collect(),
            );
            let other_keys = Arc::new(
                (32u64..64)
                    .map(|id| IndexKey::new(id.to_le_bytes()))
                    .collect(),
            );
            let first_shard = &sources[0].0;
            assert!(
                first_shard
                    .prepare_exclusions(Arc::clone(&keys), 0)
                    .is_none()
            );
            assert!(
                first_shard
                    .prepare_exclusions(Arc::new(HashSet::new()), 1 << 20)
                    .is_none()
            );
            let plans = sources
                .iter()
                .map(|(shard, _)| {
                    shard
                        .prepare_exclusions(Arc::clone(&keys), 1 << 20)
                        .unwrap()
                })
                .collect::<Vec<_>>();
            let new_tail = first_shard
                .prepare_exclusions(Arc::clone(&other_keys), 1 << 20)
                .unwrap();
            for request in [&queries[..1], queries.as_slice()] {
                // One request covers the eager direct route, two force batch.
                for _ in 0..2 {
                    for ((shard, offset), plan) in sources.iter().zip(&plans) {
                        assert!((1..=1 << 20).contains(&plan.reserved_bytes()));
                        let prepared = plan
                            .search_batch_controlled(request, 7, 2, 1, stop())
                            .unwrap();
                        let keyed = shard
                            .search_batch_excluding_controlled(
                                request,
                                7,
                                2,
                                1,
                                &keys,
                                stop(),
                            )
                            .unwrap();
                        assert_eq!(prepared.len(), request.len());
                        assert!(prepared.iter().all(|hits| hits.len() == 7));
                        assert_eq!(signatures(&prepared), signatures(&keyed));
                        for hit in prepared.iter().flatten() {
                            let id = u64::from_le_bytes(
                                hit.key.as_bytes().try_into().unwrap(),
                            );
                            assert!((*offset..*offset + 64).contains(&id));
                            assert!(!keys.contains(&hit.key));
                        }
                    }
                    let changed = new_tail
                        .search_batch_controlled(request, 7, 2, 1, stop())
                        .unwrap();
                    let expected = first_shard
                        .search_batch_excluding_controlled(
                            request,
                            7,
                            2,
                            1,
                            &other_keys,
                            stop(),
                        )
                        .unwrap();
                    assert_eq!(signatures(&changed), signatures(&expected));
                    assert!(changed.iter().flatten().all(|hit| keys.contains(&hit.key)));
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn loaded_shard_exclusions_are_borrowed_for_eager_and_lazy() {
        let (store, resolved) = fixture().await;
        let header = IndexHeader::deserialize(&resolved.header).unwrap();
        let segments: Vec<SegmentEntry> = resolved.segments_as().unwrap();
        let eager = LoadedShard::eager(
            load_resolved_shard(&store, &resolved, 7)
                .await
                .unwrap()
                .unwrap(),
        );
        let lazy = LoadedShard::lazy(Arc::new(
            LazyIvfIndex::open(
                Arc::clone(&store),
                &resolved.index_prefix,
                resolved.commit_id,
                &header,
                &segments,
                None,
            )
            .await
            .unwrap(),
        ));
        let queries = [vec![12.5, 3.5], vec![63.0, 0.0]];
        let refs: Vec<_> = queries.iter().map(Vec::as_slice).collect();
        let signature = |hits: &[VectorHit]| {
            hits.iter()
                .map(|hit| {
                    (
                        hit.key.clone(),
                        hit.score.to_bits(),
                        hit.version,
                        hit.birth_version,
                    )
                })
                .collect::<Vec<_>>()
        };
        for shard in [eager, lazy] {
            let originals = shard.search_batch(&refs, 7, 2, 1).unwrap();
            let all = shard.search_batch(&refs, 64, 2, 1).unwrap();
            let excluded: HashSet<_> =
                all[0].iter().take(19).map(|hit| hit.key.clone()).collect();
            for request in [&refs[..1], refs.as_slice()] {
                let results = shard
                    .search_batch_excluding(request, 7, 2, 1, &excluded)
                    .unwrap();
                for (query, hits) in results.iter().enumerate() {
                    let expected: Vec<_> = all[query]
                        .iter()
                        .filter(|hit| !excluded.contains(&hit.key))
                        .take(7)
                        .cloned()
                        .collect();
                    assert_eq!(hits.len(), 7);
                    assert!(hits.iter().all(|hit| !excluded.contains(&hit.key)));
                    assert_eq!(
                        hits.iter()
                            .map(|hit| hit.score.to_bits())
                            .collect::<Vec<_>>(),
                        expected
                            .iter()
                            .map(|hit| hit.score.to_bits())
                            .collect::<Vec<_>>()
                    );
                    for hit in hits {
                        let original = all[query]
                            .iter()
                            .find(|row| row.key == hit.key)
                            .expect("returned key must be live in the original shard");
                        assert_eq!(
                            signature(std::slice::from_ref(hit)),
                            signature(std::slice::from_ref(original))
                        );
                    }
                }
            }
            for (query, hits) in shard
                .search_batch(&refs, 7, 2, 1)
                .unwrap()
                .iter()
                .enumerate()
            {
                assert_eq!(signature(hits), signature(&originals[query]));
            }
        }
    }

    #[tokio::test]
    async fn controlled_eager_single_query_preserves_probe_order_and_cancellation() {
        let signature = |hits: Vec<Vec<VectorHit>>| {
            hits.into_iter()
                .map(|hits| {
                    hits.into_iter()
                        .map(|hit| {
                            (hit.key, hit.score.to_bits(), hit.version, hit.birth_version)
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        // Identical vectors and centroids produce tied scores. A full heap
        // exposes the original per-group order at the 31/32/33-row boundaries.
        let counts = [31, 32, 33];
        let data = vec![vec![0.25; 33]; counts.iter().sum()];
        let assignments = counts
            .into_iter()
            .enumerate()
            .flat_map(|(cluster, count)| std::iter::repeat_n(cluster, count))
            .collect::<Vec<_>>();
        let centroids = vec![vec![0.0; 33]; counts.len()];
        let query = [0.125; 33];
        let queries = [query.as_slice()];
        let store =
            IndexStore::new(Arc::new(InMemory::new()), "controlled-parity".into());
        for metric in [Metric::L2, Metric::InnerProduct] {
            for bits in [1, 3, 7] {
                let trained = IvfRabitqIndex::train_with_clusters(
                    &data,
                    &centroids,
                    &assignments,
                    bits,
                    metric,
                    RotatorType::FhtKacRotator,
                    42,
                    false,
                )
                .unwrap();
                let (header, mut segments) =
                    trained.write_base_segments(&store).await.unwrap();
                for entry in &mut segments {
                    entry.birth_version = u64::from(entry.cluster_id) + 10;
                }
                let index =
                    IvfRabitqIndex::load_from_segments(&store, &header, &segments)
                        .await
                        .unwrap();
                let shard = LoadedShard::eager(Arc::new(LoadedVectorShard {
                    index: Arc::new(index),
                    commit_id: 1,
                    bytes: 0,
                    dim: header.dim,
                    metric,
                    key_kind: header.key_kind,
                }));
                for parallelism in [1, 3] {
                    for top_k in [7, data.len()] {
                        let expected = shard
                            .search_batch(&queries, top_k, counts.len(), parallelism)
                            .unwrap();
                        let actual = shard
                            .search_batch_controlled(
                                &queries,
                                top_k,
                                counts.len(),
                                parallelism,
                                Arc::new(AtomicBool::new(false)),
                            )
                            .unwrap();
                        assert_eq!(expected[0].len(), top_k);
                        assert_eq!(
                            signature(actual),
                            signature(expected),
                            "bits={bits}, metric={metric:?}, parallelism={parallelism}, top_k={top_k}"
                        );
                    }
                    let error = shard
                        .search_batch_controlled(
                            &queries,
                            7,
                            counts.len(),
                            parallelism,
                            Arc::new(AtomicBool::new(true)),
                        )
                        .unwrap_err();
                    assert!(error.to_string().contains("cancelled"), "{error}");
                }
            }
        }
    }

    #[tokio::test]
    async fn malformed_segment_transport_remains_an_error_on_load() {
        let (store, mut resolved) = fixture().await;
        resolved.segments = serde_json::json!({"invalid": "segment list"});
        assert!(load_resolved_shard(&store, &resolved, 7).await.is_err());
    }
}
