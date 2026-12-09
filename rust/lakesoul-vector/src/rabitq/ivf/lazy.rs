//! Lazy IVF clusters backed by shared immutable payload views.
//!
//! A centroid selector determines each query's ordered probes. The same ready
//! cluster scheduler and block-major kernel serve eager and lazy searches;
//! payloads and mutation masks are retained in Arc views, never cloned into a
//! temporary index per query. Concurrent misses share a cancellation-aware
//! single-flight load, scoped by the complete object-store handle identity.

use futures::future::Future;
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};

use super::batch::{
    BatchClusterSource, ClusterView, cancelled_error, is_cancelled, search_source_batch,
    search_source_batch_excluding,
};
use super::{
    BatchSearchDiagnostics, BatchSearchOptions, BatchSearchOutput, InvalidMask,
    IvfRabitqIndex, SearchParams, SearchResult, build_invalid_mask,
};
use crate::rabitq::RabitqError;
use crate::rabitq::ivf::cluster::ClusterData;
use crate::rabitq::key::IndexKey;
use crate::rabitq::mutation::MutationState;
use crate::rabitq::segment::{
    IndexHeader, IndexStore, SegmentEntry, group_by_cluster, read_segment_centroid,
    read_selector,
};

/// The store guard prevents address reuse while a cached payload is retained.
/// Different buckets/stores with identical prefixes never share cache entries.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ClusterKey {
    store: usize,
    prefix: String,
    commit_id: i64,
    cluster_id: u32,
}

pub(super) struct LoadedCluster {
    pub(super) data: ClusterData,
    pub(super) invalid_mask: InvalidMask,
    _store_guard: Arc<dyn ObjectStore>,
}

impl LoadedCluster {
    fn memory_bytes(&self) -> usize {
        self.data.memory_bytes() + self.invalid_mask.memory_usage()
    }
}

struct CacheEntry {
    value: Arc<LoadedCluster>,
    stamp: u64,
}

struct ClusterCache {
    entries: HashMap<ClusterKey, CacheEntry>,
    /// (key, stamp) queue for clock/LRU eviction; stale stamps are skipped
    /// lazily so a hit is O(1) instead of scanning the whole order.
    order: VecDeque<(ClusterKey, u64)>,
    bytes: usize,
    max_bytes: usize,
    clock: u64,
}

impl ClusterCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
            max_bytes,
            clock: 0,
        }
    }

    fn get(&mut self, key: &ClusterKey) -> Option<Arc<LoadedCluster>> {
        let stamp = self.clock;
        self.clock += 1;
        let entry = self.entries.get_mut(key)?;
        entry.stamp = stamp;
        let value = Arc::clone(&entry.value);
        self.order.push_back((key.clone(), stamp));
        self.trim_order();
        Some(value)
    }

    /// Drop stale stamps once the queue outgrows the live entries.
    ///
    /// Every hit appends a stamp; with a working set that fits, eviction never
    /// runs and the queue would otherwise grow with every cache hit (a 10k
    /// batch at nprobe=512 appends millions of `ClusterKey`s).
    fn trim_order(&mut self) {
        let limit = (self.entries.len().saturating_mul(8)).max(1024);
        if self.order.len() <= limit {
            return;
        }
        let entries = &self.entries;
        self.order
            .retain(|(key, stamp)| entries.get(key).map(|entry| entry.stamp) == Some(*stamp));
    }

    fn put(&mut self, key: ClusterKey, value: Arc<LoadedCluster>) {
        let bytes = value.memory_bytes();
        if bytes > self.max_bytes || self.max_bytes == 0 {
            return;
        }
        if let Some(old) = self.entries.remove(&key) {
            self.bytes = self.bytes.saturating_sub(old.value.memory_bytes());
        }
        let stamp = self.clock;
        self.clock += 1;
        self.entries.insert(
            key.clone(),
            CacheEntry {
                value,
                stamp,
            },
        );
        self.order.push_back((key, stamp));
        self.bytes = self.bytes.saturating_add(bytes);
        while self.bytes > self.max_bytes {
            let Some((oldest, seen)) = self.order.pop_front() else {
                break;
            };
            let current = self.entries.get(&oldest).map(|entry| entry.stamp);
            if current != Some(seen) {
                continue;
            }
            if let Some(old) = self.entries.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(old.value.memory_bytes());
            }
        }
        self.trim_order();
    }
}

static CACHE_HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static CACHE_MISSES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static CLUSTER_LOADS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Process-wide lazy-cluster cache counters and resident/max bytes.
pub fn cluster_cache_stats() -> (u64, u64, u64, usize, usize) {
    use std::sync::atomic::Ordering;
    let (resident, max) = CLUSTER_CACHES
        .iter()
        .map(|cache| {
            cache
                .lock()
                .map(|cache| (cache.bytes, cache.max_bytes))
                .unwrap_or((0, 0))
        })
        .fold((0usize, 0usize), |acc, item| (acc.0 + item.0, acc.1 + item.1));
    (
        CACHE_HITS.load(Ordering::Relaxed),
        CACHE_MISSES.load(Ordering::Relaxed),
        CLUSTER_LOADS.load(Ordering::Relaxed),
        resident,
        max,
    )
}

type ClusterFlight = tokio::sync::OnceCell<Arc<LoadedCluster>>;
const CACHE_SHARDS: usize = 64;
static CLUSTER_CACHES: LazyLock<Vec<Mutex<ClusterCache>>> = LazyLock::new(|| {
    let total = crate::cache_config::config().cluster_bytes();
    let per_shard = (total / CACHE_SHARDS).max(1);
    (0..CACHE_SHARDS)
        .map(|_| Mutex::new(ClusterCache::new(per_shard)))
        .collect()
});

fn cache_shard(key: &ClusterKey) -> usize {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    (hasher.finish() as usize) % CACHE_SHARDS
}
// Weak references coalesce overlapping reads without retaining evicted payloads.
static CLUSTER_FLIGHTS: LazyLock<Mutex<HashMap<ClusterKey, Weak<ClusterFlight>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Drop cached clusters and pending flight registrations for one index prefix.
pub fn invalidate_prefix(prefix: &str) {
    let prefix = prefix.trim_end_matches('/');
    for shard in CLUSTER_CACHES.iter() {
        if let Ok(mut cache) = shard.lock() {
            let stale: Vec<_> = cache
                .entries
                .keys()
                .filter(|key| key.prefix == prefix)
                .cloned()
                .collect();
            for key in stale {
                if let Some(old) = cache.entries.remove(&key) {
                    cache.bytes = cache.bytes.saturating_sub(old.value.memory_bytes());
                }
            }
        }
    }
    if let Ok(mut flights) = CLUSTER_FLIGHTS.lock() {
        flights.retain(|key, flight| key.prefix != prefix && flight.strong_count() > 0);
    }
}

/// A shard that loads only selected cluster payloads.
pub struct LazyIvfIndex {
    store: Arc<dyn ObjectStore>,
    index_prefix: String,
    commit_id: i64,
    header: IndexHeader,
    selector: IvfRabitqIndex,
    /// Real cluster id for each position in the selector's centroid vector.
    cluster_ids: Vec<u32>,
    segments: HashMap<u32, Vec<SegmentEntry>>,
    mutation: Option<MutationState>,
    runtime: tokio::runtime::Handle,
    /// Set once when the first query schedules a background full-shard warm.
    warm_scheduled: AtomicBool,
}

impl LazyIvfIndex {
    /// Build a centroid-only selector from the first segment of each cluster.
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        index_prefix: &str,
        commit_id: i64,
        header: &IndexHeader,
        segments: &[SegmentEntry],
        mutation: Option<MutationState>,
    ) -> Result<Self, RabitqError> {
        let cluster_map = group_by_cluster(segments);
        let entry_list: Vec<(u32, SegmentEntry)> = cluster_map
            .iter()
            .filter_map(|(cid, entries)| {
                entries
                    .iter()
                    .min_by_key(|entry| entry.segment_version)
                    .map(|entry| (*cid, entry.clone()))
            })
            .collect();
        let store_handle = Arc::clone(&store);
        let prefix = index_prefix.to_string();
        let padded_dim = header.padded_dim;
        let istore = IndexStore::new(Arc::clone(&store_handle), prefix.clone());
        // One GET for the whole centroid directory when the index was built
        // with the optional selector artifact; old indexes fall back to the
        // per-cluster ranged reads below.
        let selector = match read_selector(&istore).await {
            Ok(Some(entries)) if entries.len() == entry_list.len() => Some(entries),
            Ok(_) => None,
            Err(error) => {
                tracing::debug!("selector artifact unavailable ({}), falling back", error);
                None
            }
        };
        let mut centroids: Vec<(u32, Vec<f32>)> = if let Some(entries) = selector {
            entries
        } else {
            futures::stream::iter(entry_list)
                .map(|(cid, entry)| {
                    let store_handle = Arc::clone(&store_handle);
                    let prefix = prefix.clone();
                    async move {
                        let istore = IndexStore::new(store_handle, prefix);
                        let (_, centroid) = read_segment_centroid(
                            &istore,
                            &entry.segment_filename,
                            padded_dim,
                        )
                        .await?;
                        Ok::<_, RabitqError>((cid, centroid))
                    }
                })
                .buffer_unordered(64)
                .try_collect()
                .await?
        };
        // Async completion order must not change cluster-ID tie breaking.
        centroids.sort_unstable_by_key(|(cid, _)| *cid);
        let cluster_ids: Vec<u32> = centroids.iter().map(|(cid, _)| *cid).collect();
        let selector = IvfRabitqIndex::from_centroids(
            header,
            centroids
                .into_iter()
                .map(|(_, centroid)| centroid)
                .collect(),
        )?;
        Ok(Self {
            store,
            index_prefix: index_prefix.trim_end_matches('/').to_string(),
            commit_id,
            header: header.clone(),
            selector,
            cluster_ids,
            segments: cluster_map.into_iter().collect(),
            mutation,
            runtime: tokio::runtime::Handle::current(),
            warm_scheduled: AtomicBool::new(false),
        })
    }

    pub fn dim(&self) -> usize {
        self.header.dim
    }

    pub fn cluster_count(&self) -> usize {
        self.selector.cluster_count()
    }

    pub(super) fn exclusion_row_limit(&self, position: usize) -> Option<usize> {
        let cid = self.cluster_ids.get(position)?;
        self.segments
            .get(cid)?
            .iter()
            .try_fold(0usize, |total, entry| {
                total.checked_add(usize::try_from(entry.num_vectors).ok()?)
            })
    }

    /// Resident selector/metadata footprint; payloads use the shared cache.
    pub fn memory_bytes(&self) -> usize {
        self.selector.memory_bytes()
    }

    /// Schedule a one-time background warm of every cluster in this shard.
    ///
    /// Lazy loading keeps the first query small, but a new random query still
    /// selects different clusters and would otherwise pay one object-store
    /// round trip per cluster. Warming after the first query lets later
    /// queries hit the cluster cache; it runs off the query path and is
    /// bounded by the existing cluster cache budget (entries that do not fit
    /// are simply evicted).
    pub fn schedule_warm_all(self: &Arc<Self>) {
        if self.warm_scheduled.swap(true, Ordering::Relaxed) {
            return;
        }
        // Warming the whole shard is only useful when the decoded payloads can
        // actually remain resident. If the index is larger than the cluster
        // budget, warming would evict the clusters a repeated query just used;
        // skip it and keep the demand-driven cache intact.
        let raw_bytes: u64 = self
            .segments
            .values()
            .flatten()
            .map(|entry| entry.file_size)
            .sum();
        let budget = crate::cache_config::config().cluster_bytes() as u64;
        if raw_bytes == 0 || raw_bytes.saturating_mul(8) > budget {
            return;
        }
        let shard = Arc::clone(self);
        self.runtime.spawn(async move {
            const WARM_CONCURRENCY: usize = 32;
            let ids = shard.cluster_ids.clone();
            let _ = futures::stream::iter(ids)
                .map(|cluster_id| {
                    let shard = Arc::clone(&shard);
                    async move {
                        let mut diagnostics = BatchSearchDiagnostics::default();
                        shard
                            .load_cluster(cluster_id, None, &mut diagnostics)
                            .await
                            .map(|_| ())
                    }
                })
                .buffer_unordered(WARM_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
        });
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::task::block_in_place(|| self.runtime.block_on(future))
        } else {
            self.runtime.block_on(future)
        }
    }

    fn cluster_key(&self, cluster_id: u32) -> ClusterKey {
        ClusterKey {
            store: Arc::as_ptr(&self.store) as *const () as usize,
            prefix: self.index_prefix.clone(),
            commit_id: self.commit_id,
            cluster_id,
        }
    }

    async fn read_cluster(
        &self,
        cluster_id: u32,
        cancel: Option<&AtomicBool>,
    ) -> Result<Arc<LoadedCluster>, RabitqError> {
        let Some(entries) = self.segments.get(&cluster_id) else {
            return Err(RabitqError::InvalidPersistence(
                "cluster missing from index segments",
            ));
        };
        let istore = IndexStore::new(self.store.clone(), self.index_prefix.clone());
        // On-demand split: v2 segments keep only the core section resident and
        // fetch candidate ex payloads by range; v1 segments map their L2 file
        // and slice per candidate. Cached v2 files are mmap-ed, cold v2
        // clusters decode the core by ranged reads, everything else loads the
        // resident layout so correctness never depends on the cache.
        // Multi-segment clusters (base + delta) are decoded resident: their
        // merged span bookkeeping is more involved than an unmoving index and
        // correctness must not depend on the cache.
        let split_enabled =
            crate::rabitq::segment::ex_split_enabled() && entries.len() == 1;
        let cold_v2_candidate = split_enabled;
        let mut datas = Vec::with_capacity(entries.len());
        for entry in entries.iter() {
            if is_cancelled(cancel) {
                return Err(cancelled_error());
            }
            let cache_key = istore.segment_cache_key(&entry.segment_filename);
            let mut data = if split_enabled {
                if let Some(mapping) = crate::rabitq::segment::map_cached_segment(&cache_key) {
                    let header = 4 + cache_key.len();
                    let segment_bytes = &mapping[header..];
                    if crate::rabitq::segment::is_v2_bytes(segment_bytes) {
                        let mut data =
                            crate::rabitq::segment::decode_segment_v2_cached(segment_bytes)?;
                        data.ex_split_key = Some(cache_key.clone());
                        data
                    } else {
                        let mut data = crate::rabitq::segment::decode_segment_bytes_split(
                            segment_bytes,
                            false,
                        )?;
                        data.ex_split_key = Some(cache_key.clone());
                        data
                    }
                } else if cold_v2_candidate
                    && crate::rabitq::segment::is_v2_segment(&istore, &entry.segment_filename)
                        .await
                        .map_err(|error| {
                            RabitqError::Io(format!(
                                "cold v2 format probe failed: cluster={} segment={} error={error}",
                                cluster_id, entry.segment_filename
                            ))
                        })?
                {
                    let (mut data, ex_base, stride, nv, crcs) =
                        crate::rabitq::segment::read_segment_v2_core(
                            &istore,
                            &entry.segment_filename,
                        )
                        .await
                        .map_err(|error| {
                            RabitqError::Io(format!(
                                "cold v2 cluster load failed: cluster={} segment={} error={error}",
                                cluster_id, entry.segment_filename
                            ))
                        })?;
                    data.cold_ex = Some(crate::rabitq::segment::make_cold_source(
                        Arc::clone(&self.store),
                        self.index_prefix.clone(),
                        tokio::runtime::Handle::current(),
                        &entry.segment_filename,
                        ex_base,
                        stride,
                        nv,
                        crcs,
                    ));
                    data
                } else {
                    crate::rabitq::segment::read_segment_full_with_split(
                        &istore,
                        &entry.segment_filename,
                        false,
                    )
                    .await?
                }
            } else {
                crate::rabitq::segment::read_segment_full(&istore, &entry.segment_filename).await?
            };
            data.birth_version = entry.birth_version;
            datas.push(data);
        }
        // Validate mapped spans; any failure re-reads the resident layout so a
        // candidate can never silently lose its ex refinement.
        if split_enabled
            && datas.iter().any(|data| data.ex_split_key.is_some())
            && !datas.iter().all(|data| {
                let Some(key) = data.ex_split_key.as_deref() else {
                    return true;
                };
                crate::rabitq::segment::map_cached_segment(key).is_some_and(|mapping| {
                    let body_start = 4 + key.len() as u64;
                    crate::rabitq::segment::validate_cached_ex(
                        &mapping,
                        body_start,
                        data.ex_len_prefix,
                        data.ex_base,
                        data.ex_stride,
                        data.ex_payload,
                    )
                })
            })
        {
            let mut repair = Vec::with_capacity(entries.len());
            for entry in entries.iter() {
                let mut data = crate::rabitq::segment::read_segment_full_with_split(
                    &istore,
                    &entry.segment_filename,
                    false,
                )
                .await?;
                data.birth_version = entry.birth_version;
                repair.push(data);
            }
            datas = repair;
        }
        if is_cancelled(cancel) {
            return Err(cancelled_error());
        }
        let data = ClusterData::merge_segments_sequential(datas)?;
        let valid: Vec<_> = (0..data.num_vectors)
            .map(|position| {
                self.mutation.as_ref().is_none_or(|mutation| {
                    mutation.is_valid(
                        &data.ids[position],
                        data.ids_birth.get(position).copied().unwrap_or(0),
                    )
                })
            })
            .collect();
        Ok(Arc::new(LoadedCluster {
            data,
            invalid_mask: build_invalid_mask(&valid),
            _store_guard: Arc::clone(&self.store),
        }))
    }

    async fn load_cluster(
        &self,
        cluster_id: u32,
        cancel: Option<&AtomicBool>,
        diagnostics: &mut BatchSearchDiagnostics,
    ) -> Result<Arc<LoadedCluster>, RabitqError> {
        if is_cancelled(cancel) {
            return Err(cancelled_error());
        }
        let key = self.cluster_key(cluster_id);
        let shard_index = cache_shard(&key);
        if let Ok(mut cache) = CLUSTER_CACHES[shard_index].lock()
            && let Some(cluster) = cache.get(&key)
        {
            diagnostics.cluster_cache_hits += 1;
            CACHE_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Ok(cluster);
        }
        let flight = {
            let mut flights = CLUSTER_FLIGHTS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(flight) = flights.get(&key).and_then(Weak::upgrade) {
                flight
            } else {
                // Clean dead keys without retaining one entry per ever-seen cid.
                flights.retain(|_, flight| flight.strong_count() > 0);
                let flight = Arc::new(ClusterFlight::new());
                flights.insert(key.clone(), Arc::downgrade(&flight));
                flight
            }
        };
        let initialized_here = AtomicBool::new(false);
        let future = flight.get_or_try_init(|| async {
            // A preceding flight may have populated the LRU between our first
            // cache lookup and taking the flight registration lock.
            if let Ok(mut cache) = CLUSTER_CACHES[shard_index].lock()
                && let Some(cluster) = cache.get(&key)
            {
                return Ok::<_, RabitqError>(cluster);
            }
            initialized_here.store(true, Ordering::Relaxed);
            CACHE_MISSES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            CLUSTER_LOADS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let cluster = self.read_cluster(cluster_id, cancel).await?;
            if let Ok(mut cache) = CLUSTER_CACHES[shard_index].lock() {
                cache.put(key.clone(), Arc::clone(&cluster));
            }
            Ok(cluster)
        });
        tokio::pin!(future);
        let result = if cancel.is_some() {
            loop {
                tokio::select! {
                    result = &mut future => break result,
                    _ = tokio::time::sleep(std::time::Duration::from_millis(5)) => {
                        if is_cancelled(cancel) {
                            return Err(cancelled_error());
                        }
                    }
                }
            }
        } else {
            future.await
        };
        if initialized_here.load(Ordering::Relaxed) {
            diagnostics.lazy_cluster_loads += 1;
        } else {
            diagnostics.singleflight_waits += 1;
        }
        result.map(Arc::clone)
    }

    /// Search a single query without cloning selected cluster payloads.
    pub fn search(
        &self,
        query: &[f32],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
    ) -> Result<Vec<SearchResult>, RabitqError> {
        self.search_batch_with_options(
            &[query],
            SearchParams::new(top_k, nprobe),
            &BatchSearchOptions {
                parallelism,
                ..Default::default()
            },
        )
        .results
        .pop()
        .unwrap()
    }

    /// Batch search with shared payloads and block-major ready-cluster scans.
    pub fn search_batch(
        &self,
        queries: &[&[f32]],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
    ) -> Vec<Result<Vec<SearchResult>, RabitqError>> {
        self.search_batch_with_options(
            queries,
            SearchParams::new(top_k, nprobe),
            &BatchSearchOptions {
                parallelism,
                ..Default::default()
            },
        )
        .results
    }

    /// Search with request-local exclusions without modifying cached payloads
    /// or their durable mutation masks.
    pub fn search_batch_excluding(
        &self,
        queries: &[&[f32]],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
        excluded: &HashSet<IndexKey>,
    ) -> Vec<Result<Vec<SearchResult>, RabitqError>> {
        search_source_batch_excluding(
            self,
            queries,
            SearchParams::new(top_k, nprobe),
            &BatchSearchOptions {
                parallelism,
                ..Default::default()
            },
            Some(excluded),
        )
        .results
    }

    pub fn search_batch_excluding_controlled(
        &self,
        queries: &[&[f32]],
        params: SearchParams,
        excluded: &HashSet<IndexKey>,
        cancel: Arc<AtomicBool>,
    ) -> Vec<Result<Vec<SearchResult>, RabitqError>> {
        search_source_batch_excluding(
            self,
            queries,
            params,
            &BatchSearchOptions {
                parallelism: params.parallelism,
                cancellation: Some(cancel),
                ..Default::default()
            },
            Some(excluded),
        )
        .results
    }

    pub fn search_batch_controlled(
        &self,
        queries: &[&[f32]],
        top_k: usize,
        nprobe: usize,
        parallelism: usize,
        cancel: Arc<AtomicBool>,
    ) -> Vec<Result<Vec<SearchResult>, RabitqError>> {
        self.search_batch_with_options(
            queries,
            SearchParams::new(top_k, nprobe),
            &BatchSearchOptions {
                parallelism,
                cancellation: Some(cancel),
                ..Default::default()
            },
        )
        .results
    }

    pub fn search_batch_with_options(
        &self,
        queries: &[&[f32]],
        params: SearchParams,
        options: &BatchSearchOptions,
    ) -> BatchSearchOutput {
        search_source_batch(self, queries, params, options)
    }
}

impl BatchClusterSource for LazyIvfIndex {
    fn selector(&self) -> &IvfRabitqIndex {
        &self.selector
    }

    fn has_vectors(&self) -> bool {
        !self.cluster_ids.is_empty()
    }

    fn prefetch_clusters(
        &self,
        positions: &[usize],
        cancel: Option<&AtomicBool>,
    ) -> Result<(), RabitqError> {
        // Keep the memory/warm-up bound independent of nprobe: a cold query
        // loads selected payloads concurrently instead of one network round
        // trip per cluster in the scan loop.
        const MAX_PREFETCH_CLUSTERS: usize = 512;
        const PREFETCH_CONCURRENCY: usize = 512;
        let mut unique = HashSet::new();
        let cluster_ids: Vec<u32> = positions
            .iter()
            .take(MAX_PREFETCH_CLUSTERS)
            .filter_map(|position| self.cluster_ids.get(*position).copied())
            .filter(|cluster_id| unique.insert(*cluster_id))
            .collect();
        if cluster_ids.is_empty() {
            return Ok(());
        }
        self.block_on(async move {
            futures::stream::iter(cluster_ids)
                .map(|cluster_id| async move {
                    let mut diagnostics = BatchSearchDiagnostics::default();
                    self.load_cluster(cluster_id, cancel, &mut diagnostics)
                        .await
                        .map(|_| ())
                })
                .buffer_unordered(PREFETCH_CONCURRENCY)
                .try_collect::<Vec<_>>()
                .await
                .map(|_| ())
        })
    }

    fn cluster(
        &self,
        position: usize,
        cancel: Option<&AtomicBool>,
        diagnostics: &mut BatchSearchDiagnostics,
    ) -> Result<ClusterView<'_>, RabitqError> {
        let cid = self.cluster_ids.get(position).copied().ok_or(
            RabitqError::InvalidPersistence("selected cluster is missing"),
        )?;
        self.block_on(self.load_cluster(cid, cancel, diagnostics))
            .map(ClusterView::Shared)
    }
}

#[cfg(test)]
#[path = "lazy_batch_tests.rs"]
mod batch_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rabitq::{
        IdAndVecBatch, IvfRabitqBuilder, Metric, RotatorType, SearchParams,
    };
    use object_store::memory::InMemory;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lazy_search_matches_eager_search() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = "lazy-test/";
        let dim = 8usize;
        let batch = IdAndVecBatch {
            ids: (0u64..512)
                .map(|id| crate::rabitq::key::IndexKey::new(id.to_le_bytes()))
                .collect(),
            vectors: (0..512)
                .flat_map(|id| {
                    (0..dim).map(move |d| ((id * 13 + d as u64 * 7) % 101) as f32)
                })
                .collect(),
        };
        let mut builder = IvfRabitqBuilder::new(
            dim,
            64,
            7,
            Metric::L2,
            RotatorType::FhtKacRotator,
            7,
            false,
            7,
        );
        builder.insert_batch(batch.clone()).unwrap();
        let index = builder
            .build(|| futures::stream::iter(vec![batch.clone()]))
            .await
            .unwrap();
        let istore = IndexStore::new(Arc::clone(&store), prefix.to_string());
        let (header, segments) = index.write_base_segments(&istore).await.unwrap();
        let eager = IvfRabitqIndex::load_from_segments(&istore, &header, &segments)
            .await
            .unwrap();
        let lazy =
            LazyIvfIndex::open(Arc::clone(&store), prefix, 1, &header, &segments, None)
                .await
                .unwrap();
        let query = vec![1.0f32, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let expected = eager
            .search(&query, SearchParams::new(10, 8).with_parallelism(1))
            .unwrap();
        let actual = lazy.search(&query, 10, 8, 1).unwrap();
        assert_eq!(expected, actual);
    }
}
