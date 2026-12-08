//! Bounded, block-major IVF batch search.
//!
//! A query advances only when its next selected cluster is scanned. Queries
//! ready for the same cluster share the payload and scan each 32-vector block
//! before moving to the next block. This preserves the single-query probe and
//! heap-pruning order while reusing the hot block across several query LUTs.

#[cfg(test)]
#[path = "batch_tests.rs"]
pub(super) mod tests;

use std::collections::{BTreeMap, BinaryHeap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};

use rayon::prelude::*;

use super::cluster::ClusterData;
use super::lazy::LoadedCluster;
use super::lut::{HeapCandidate, HeapEntry, QueryPrecomputed};
use super::{
    InvalidMask, IvfRabitqIndex, KeyFilter, SearchParams, SearchResult, push_top_k,
};
use crate::rabitq::fastscan_kernel::{FastScanLutView, compute_fastscan_batch};
use crate::rabitq::key::IndexKey;
use crate::rabitq::math::{dot, l2_distance_sqr};
use crate::rabitq::{Metric, RabitqError, simd};
use std::collections::HashSet;

/// Controls the memory and CPU budget of a single batch request.
#[derive(Debug, Clone)]
pub struct BatchSearchOptions {
    /// Queries prepared together; clamped to 1..=256 to bound LUT/heap memory.
    pub query_tile_size: usize,
    /// Concurrent tile workers, bounded by the process-wide batch pool.
    pub parallelism: usize,
    /// Checked before preparation, cluster loads, and every FastScan block.
    pub cancellation: Option<Arc<AtomicBool>>,
}

impl Default for BatchSearchOptions {
    fn default() -> Self {
        Self {
            query_tile_size: 32,
            parallelism: default_batch_parallelism(),
            cancellation: None,
        }
    }
}

/// Counters distinguish physical block visits from query/block evaluations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BatchSearchDiagnostics {
    pub queries: usize,
    pub query_tiles: usize,
    pub workers: usize,
    pub peak_tile_queries: usize,
    /// Ready-cluster groups visited (one shared payload view per group).
    pub cluster_visits: usize,
    pub query_cluster_visits: usize,
    /// Packed blocks whose slices were obtained once for a ready-query group.
    pub block_reads: usize,
    pub query_block_evaluations: usize,
    /// Additional query evaluations that reused a block already being scanned.
    pub shared_block_reuses: usize,
    pub pending_vector_reads: usize,
    pub refinements: usize,
    pub candidates: usize,
    /// Cold-path positions fetched, payloads refined and payload bytes.
    pub cold_positions: usize,
    pub cold_refined: usize,
    pub cold_bytes: usize,
    pub lazy_cluster_loads: usize,
    pub cluster_cache_hits: usize,
    pub singleflight_waits: usize,
    pub cancelled_queries: usize,
}

impl BatchSearchDiagnostics {
    fn merge(&mut self, other: Self) {
        self.queries += other.queries;
        self.query_tiles += other.query_tiles;
        self.peak_tile_queries = self.peak_tile_queries.max(other.peak_tile_queries);
        self.cluster_visits += other.cluster_visits;
        self.query_cluster_visits += other.query_cluster_visits;
        self.block_reads += other.block_reads;
        self.query_block_evaluations += other.query_block_evaluations;
        self.shared_block_reuses += other.shared_block_reuses;
        self.pending_vector_reads += other.pending_vector_reads;
        self.refinements += other.refinements;
        self.candidates += other.candidates;
        self.cold_positions += other.cold_positions;
        self.cold_refined += other.cold_refined;
        self.cold_bytes += other.cold_bytes;
        self.lazy_cluster_loads += other.lazy_cluster_loads;
        self.cluster_cache_hits += other.cluster_cache_hits;
        self.singleflight_waits += other.singleflight_waits;
        self.cancelled_queries += other.cancelled_queries;
    }
}

#[derive(Debug)]
pub struct BatchSearchOutput {
    /// One result per input query, in input order, including validation errors.
    pub results: Vec<Result<Vec<SearchResult>, RabitqError>>,
    pub diagnostics: BatchSearchDiagnostics,
}

/// A single shared pool prevents nested Rayon query/cluster thread explosions.
/// The cap also bounds simultaneous lazy payload reads across requests.
static BATCH_POOL: LazyLock<Option<rayon::ThreadPool>> = LazyLock::new(|| {
    rayon::ThreadPoolBuilder::new()
        .num_threads(default_batch_parallelism())
        .thread_name(|index| format!("ivf-batch-{index}"))
        .build()
        .ok()
});

pub(super) fn default_batch_parallelism() -> usize {
    std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
        .min(16)
}

/// Map independent CPU jobs on the shared bounded IVF pool, preserving order.
/// Each request submits at most `parallelism` workers; each worker processes a
/// sequential job slice and never starts nested cluster-parallel work.
pub fn map_batch_jobs<T, R, F>(jobs: Vec<T>, parallelism: usize, work: F) -> Vec<R>
where
    T: Send,
    R: Send,
    F: Fn(T) -> R + Send + Sync,
{
    if jobs.is_empty() {
        return Vec::new();
    }
    let workers = parallelism
        .max(1)
        .min(default_batch_parallelism())
        .min(jobs.len());
    let mut groups: Vec<Vec<(usize, T)>> = (0..workers).map(|_| Vec::new()).collect();
    for (position, job) in jobs.into_iter().enumerate() {
        groups[position % workers].push((position, job));
    }
    let run = |group: Vec<(usize, T)>| {
        group
            .into_iter()
            .map(|(position, job)| (position, work(job)))
            .collect::<Vec<_>>()
    };
    let mut results = if let Some(pool) = BATCH_POOL.as_ref() {
        pool.install(|| {
            groups
                .into_par_iter()
                .flat_map_iter(run)
                .collect::<Vec<_>>()
        })
    } else {
        groups.into_iter().flat_map(run).collect()
    };
    results.sort_unstable_by_key(|(position, _)| *position);
    results.into_iter().map(|(_, result)| result).collect()
}

pub(super) fn is_cancelled(cancel: Option<&AtomicBool>) -> bool {
    cancel.is_some_and(|flag| flag.load(Ordering::Relaxed))
}

pub(super) fn cancelled_error() -> RabitqError {
    RabitqError::InvalidConfig("vector batch search cancelled")
}

pub(super) enum ClusterView<'a> {
    Borrowed(&'a ClusterData, &'a InvalidMask),
    Shared(Arc<LoadedCluster>),
}

impl ClusterView<'_> {
    fn data(&self) -> &ClusterData {
        match self {
            Self::Borrowed(data, _) => data,
            Self::Shared(loaded) => &loaded.data,
        }
    }

    fn invalid_mask(&self) -> &InvalidMask {
        match self {
            Self::Borrowed(_, mask) => mask,
            Self::Shared(loaded) => &loaded.invalid_mask,
        }
    }
}

pub(super) trait BatchClusterSource: Sync {
    fn selector(&self) -> &IvfRabitqIndex;
    fn has_vectors(&self) -> bool;
    fn cluster(
        &self,
        position: usize,
        cancel: Option<&AtomicBool>,
        diagnostics: &mut BatchSearchDiagnostics,
    ) -> Result<ClusterView<'_>, RabitqError>;

    /// Optional demand prefetch: load clusters that the upcoming probe rounds
    /// will visit, before the block-major loop starts asking for them one at a
    /// time. Implementations must preserve observable search order; this is
    /// only a cache warm-up. The default is a no-op (eager source).
    fn prefetch_clusters(
        &self,
        _positions: &[usize],
        _cancel: Option<&AtomicBool>,
    ) -> Result<(), RabitqError> {
        Ok(())
    }
}

impl BatchClusterSource for IvfRabitqIndex {
    fn selector(&self) -> &IvfRabitqIndex {
        self
    }

    fn has_vectors(&self) -> bool {
        !self.is_empty()
    }

    fn cluster(
        &self,
        position: usize,
        _cancel: Option<&AtomicBool>,
        _diagnostics: &mut BatchSearchDiagnostics,
    ) -> Result<ClusterView<'_>, RabitqError> {
        Ok(ClusterView::Borrowed(
            &self.clusters[position],
            &self.invalid_masks[position],
        ))
    }
}

struct PreparedQuery {
    precomputed: QueryPrecomputed,
    selected: Vec<usize>,
    next_cluster: usize,
    heap: BinaryHeap<HeapEntry>,
}

struct QuerySlot {
    prepared: Option<PreparedQuery>,
    error: Option<RabitqError>,
    /// K smallest safe upper bounds seen so far (ascending). Their last entry
    /// is a threshold no true top-k distance can exceed, so pruning with it
    /// stays exact even before the refined heap fills.
    upper_bounds: Vec<f32>,
}

impl QuerySlot {
    fn fail(&mut self, error: RabitqError) {
        self.prepared = None;
        self.error = Some(error);
    }

    /// Insert one safe upper bound, keeping the `top_k` smallest.
    fn seed_upper_bound(&mut self, upper: f32, top_k: usize) {
        if !upper.is_finite() {
            return;
        }
        let bounds = &mut self.upper_bounds;
        if bounds.len() >= top_k {
            if upper >= bounds[bounds.len() - 1] {
                return;
            }
            bounds.pop();
        }
        let position = bounds.partition_point(|value| *value <= upper);
        bounds.insert(position, upper);
    }

    fn upper_threshold(&self, top_k: usize) -> Option<f32> {
        (self.upper_bounds.len() >= top_k).then(|| self.upper_bounds[self.upper_bounds.len() - 1])
    }
}

impl IvfRabitqIndex {
    /// A cancellation-aware batch entry point with an explicit request budget.
    /// CPU parallelism applies across query tiles, never inside their clusters.
    pub fn batch_search_controlled(
        &self,
        queries: &[&[f32]],
        params: SearchParams,
        cancel: Arc<AtomicBool>,
    ) -> Vec<Result<Vec<SearchResult>, RabitqError>> {
        self.batch_search_with_options(
            queries,
            params,
            &BatchSearchOptions {
                parallelism: params.parallelism,
                cancellation: Some(cancel),
                ..Default::default()
            },
        )
        .results
    }

    /// Block-major batch search with diagnostics and bounded query preparation.
    pub fn batch_search_with_options(
        &self,
        queries: &[&[f32]],
        params: SearchParams,
        options: &BatchSearchOptions,
    ) -> BatchSearchOutput {
        search_source_batch(self, queries, params, options)
    }

    /// Search with a borrowed request-local exclusion set. Durable mutation
    /// masks remain in effect, and excluded rows cannot tighten top-k pruning.
    pub fn batch_search_excluding(
        &self,
        queries: &[&[f32]],
        params: SearchParams,
        excluded: &HashSet<IndexKey>,
    ) -> Vec<Result<Vec<SearchResult>, RabitqError>> {
        search_source_batch_excluding(
            self,
            queries,
            params,
            &BatchSearchOptions {
                parallelism: params.parallelism,
                ..Default::default()
            },
            Some(excluded),
        )
        .results
    }

    /// Keyed exclusion fallback with the same bounded batch engine and cancellation.
    pub fn batch_search_excluding_controlled(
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

    /// Select probes from an already rotated query, avoiding a second rotation.
    fn select_clusters_rotated(&self, rotated: &[f32], nprobe: usize) -> Vec<usize> {
        let mut scores: Vec<_> = self
            .clusters
            .iter()
            .enumerate()
            .map(|(id, cluster)| super::ClusterScore {
                id,
                score: match self.metric {
                    Metric::L2 => l2_distance_sqr(rotated, &cluster.centroid),
                    Metric::InnerProduct => dot(rotated, &cluster.centroid),
                },
            })
            .collect();
        let nprobe = nprobe.max(1).min(scores.len());
        let compare = match self.metric {
            Metric::L2 => super::ClusterScore::l2_order,
            Metric::InnerProduct => super::ClusterScore::ip_order,
        };
        if nprobe < scores.len() {
            scores.select_nth_unstable_by(nprobe, compare);
            scores.truncate(nprobe);
        }
        scores.sort_unstable_by(compare);
        scores.into_iter().map(super::ClusterScore::id).collect()
    }
}

pub(super) fn search_source_batch<S: BatchClusterSource>(
    source: &S,
    queries: &[&[f32]],
    params: SearchParams,
    options: &BatchSearchOptions,
) -> BatchSearchOutput {
    search_source_batch_excluding(source, queries, params, options, None)
}

pub(super) fn search_source_batch_excluding<S: BatchClusterSource>(
    source: &S,
    queries: &[&[f32]],
    params: SearchParams,
    options: &BatchSearchOptions,
    excluded: Option<&HashSet<IndexKey>>,
) -> BatchSearchOutput {
    let filter = excluded
        .filter(|keys| !keys.is_empty())
        .map(KeyFilter::Exclude);
    search_source_batch_filtered(source, queries, params, options, filter)
}

pub(super) fn search_source_batch_filtered<S: BatchClusterSource>(
    source: &S,
    queries: &[&[f32]],
    params: SearchParams,
    options: &BatchSearchOptions,
    filter: Option<KeyFilter<'_>>,
) -> BatchSearchOutput {
    if queries.is_empty() {
        return BatchSearchOutput {
            results: Vec::new(),
            diagnostics: BatchSearchDiagnostics::default(),
        };
    }
    let tile_size = options.query_tile_size.clamp(1, 256);
    let tile_count = queries.len().div_ceil(tile_size);
    let workers = options
        .parallelism
        .max(1)
        .min(default_batch_parallelism())
        .min(tile_count);
    let cancel = options.cancellation.as_deref();
    let work = |worker: usize| {
        (worker..tile_count)
            .step_by(workers)
            .map(|tile| {
                let start = tile * tile_size;
                let end = (start + tile_size).min(queries.len());
                (
                    tile,
                    search_tile(source, &queries[start..end], params, cancel, filter),
                )
            })
            .collect::<Vec<_>>()
    };
    let actual_workers = if BATCH_POOL.is_some() { workers } else { 1 };
    let mut tiles = map_batch_jobs((0..workers).collect(), workers, work)
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    tiles.sort_unstable_by_key(|(tile, _)| *tile);
    let mut results = Vec::with_capacity(queries.len());
    let mut diagnostics = BatchSearchDiagnostics {
        workers: actual_workers,
        ..Default::default()
    };
    for (_, output) in tiles {
        results.extend(output.results);
        diagnostics.merge(output.diagnostics);
    }
    if std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok() {
        let (ch, cm, _cl, resident, max) = super::cluster_cache_stats();
        eprintln!(
            "[batch-profile] queries={} cache_hits={} loads={} hits_total={} misses_total={} resident={} max={}",
            diagnostics.queries,
            diagnostics.cluster_cache_hits,
            diagnostics.lazy_cluster_loads,
            ch,
            cm,
            resident,
            max
        );
    }
    BatchSearchOutput {
        results,
        diagnostics,
    }
}

fn search_tile<S: BatchClusterSource>(
    source: &S,
    queries: &[&[f32]],
    params: SearchParams,
    cancel: Option<&AtomicBool>,
    filter: Option<KeyFilter<'_>>,
) -> BatchSearchOutput {
    let selector = source.selector();
    let cold_start = crate::rabitq::segment::cold_read_stats();
    let mut diagnostics = BatchSearchDiagnostics {
        queries: queries.len(),
        query_tiles: 1,
        peak_tile_queries: queries.len(),
        ..Default::default()
    };
    let mut slots: Vec<_> = queries
        .iter()
        .map(|query| {
            let result = if is_cancelled(cancel) {
                diagnostics.cancelled_queries += 1;
                Err(cancelled_error())
            } else if !source.has_vectors() {
                Err(RabitqError::EmptyIndex)
            } else if query.len() != selector.dim {
                Err(RabitqError::DimensionMismatch {
                    expected: selector.dim,
                    got: query.len(),
                })
            } else {
                let rotated = selector.rotator.rotate(query);
                let selected = if params.top_k == 0 {
                    Vec::new()
                } else {
                    selector.select_clusters_rotated(&rotated, params.nprobe)
                };
                let mut precomputed = QueryPrecomputed::new(rotated, selector.ex_bits);
                if params.top_k != 0 {
                    precomputed.build_lut(selector.padded_dim);
                }
                Ok(PreparedQuery {
                    precomputed,
                    selected,
                    next_cluster: 0,
                    heap: BinaryHeap::new(),
                })
            };
            match result {
                Ok(prepared) => QuerySlot {
                    prepared: Some(prepared),
                    error: None,
                    upper_bounds: Vec::new(),
                },
                Err(error) => QuerySlot {
                    prepared: None,
                    error: Some(error),
                    upper_bounds: Vec::new(),
                },
            }
        })
        .collect();

    // Prefetch the clusters selected by the first round of probes. The scan
    // loop below intentionally visits only the next cluster per query (to
    // preserve pruning/tie order), which would otherwise serialize every
    // payload fetch. Prefetch is cache-only and cannot change results.
    {
        let mut positions = std::collections::BTreeSet::new();
        for slot in &slots {
            if let Some(query) = &slot.prepared {
                positions.extend(query.selected.iter().copied());
            }
        }
        if !positions.is_empty() {
            let positions: Vec<usize> = positions.into_iter().collect();
            let _ = source.prefetch_clusters(&positions, cancel);
        }
    }
    let mut t_load = std::time::Duration::ZERO;
    let mut t_scan = std::time::Duration::ZERO;
    let mut pending_cold: Vec<PendingCold> = Vec::new();
    loop {
        if is_cancelled(cancel) {
            pending_cold.clear();
            for slot in &mut slots {
                if slot.prepared.is_some() {
                    slot.fail(cancelled_error());
                    diagnostics.cancelled_queries += 1;
                }
            }
            break;
        }
        // Only the next cluster is ready for each query. Grouping all selected
        // clusters here would change pruning and equal-distance tie behavior.
        let mut ready = BTreeMap::<usize, Vec<usize>>::new();
        for (index, slot) in slots.iter().enumerate() {
            if let Some(query) = &slot.prepared
                && let Some(&cluster) = query.selected.get(query.next_cluster)
            {
                ready.entry(cluster).or_default().push(index);
            }
        }
        let Some((position, query_ids)) = ready
            .into_iter()
            .max_by(|a, b| a.1.len().cmp(&b.1.len()).then_with(|| b.0.cmp(&a.0)))
        else {
            let _ = flush_pending_cold(
                source,
                &mut pending_cold,
                &mut slots,
                params.top_k,
                cancel,
                &mut diagnostics,
            );
            break;
        };
        diagnostics.cluster_visits += 1;
        let load_started = std::time::Instant::now();
        let cluster = match source.cluster(position, cancel, &mut diagnostics) {
            Ok(cluster) => cluster,
            Err(error) => {
                if is_cancelled(cancel) {
                    continue; // Uniform cancellation is applied at the loop head.
                }
                // RabitqError can contain a non-cloneable object-store error.
                // Preserve the original error for one query and its message
                // for the other queries served by the same failing load.
                let message = error.to_string();
                let mut original = Some(error);
                for &index in &query_ids {
                    slots[index].fail(
                        original
                            .take()
                            .unwrap_or_else(|| RabitqError::Io(message.clone())),
                    );
                }
                continue;
            }
        };
        t_load += load_started.elapsed();
        let prepared_mask = match filter {
            Some(KeyFilter::Prepared(plan)) => plan.cluster_mask(
                position,
                cluster.data(),
                match &cluster {
                    ClusterView::Shared(payload) => Some(payload),
                    _ => None,
                },
                cancel,
            ),
            _ => None,
        };
        if selector.ex_bits > 0
            && let Some(cold) = cluster.data().cold_ex.as_ref()
        {
            let collect_started = std::time::Instant::now();
            let plan = match collect_cold_plan(
                selector,
                cluster.data(),
                cluster.invalid_mask(),
                &query_ids,
                &mut slots,
                params.top_k,
                cancel,
                filter,
                prepared_mask.as_deref(),
                &mut diagnostics,
            ) {
                Ok(plan) => plan,
                Err(error) => {
                    let message = error.to_string();
                    for &index in &query_ids {
                        slots[index].fail(RabitqError::Io(message.clone()));
                    }
                    continue;
                }
            };
            t_scan += collect_started.elapsed();
            diagnostics.query_cluster_visits += query_ids.len();
            for &index in &query_ids {
                slots[index].prepared.as_mut().unwrap().next_cluster += 1;
            }
            pending_cold.push(PendingCold {
                position,
                query_ids,
                cold: Arc::clone(cold),
                plan,
            });
            if pending_cold.len() >= COLD_GROUP
                && !flush_pending_cold(
                    source,
                    &mut pending_cold,
                    &mut slots,
                    params.top_k,
                    cancel,
                    &mut diagnostics,
                )
            {
                break;
            }
            continue;
        }
        let scan_started = std::time::Instant::now();
        let scanned = scan_cluster_block_major(
            selector,
            cluster.data(),
            cluster.invalid_mask(),
            &query_ids,
            &mut slots,
            params.top_k,
            cancel,
            filter,
            prepared_mask.as_deref(),
            &mut diagnostics,
        );
        t_scan += scan_started.elapsed();
        if !scanned {
            continue; // The loop above marks cancelled query slots uniformly.
        }
        diagnostics.query_cluster_visits += query_ids.len();
        for &index in &query_ids {
            slots[index].prepared.as_mut().unwrap().next_cluster += 1;
        }
    }

    if std::env::var("LAKESOUL_VECTOR_SEARCH_PROFILE").is_ok() {
        let (split_clusters, store_clusters, hits, misses) =
            crate::rabitq::ivf::cluster::ex_split_stats();
        let (cold_ex_bytes, cold_ranges, cold_core_bytes) =
            crate::rabitq::segment::cold_read_stats();
        let cold_ex_bytes = cold_ex_bytes.saturating_sub(cold_start.0);
        let cold_ranges = cold_ranges.saturating_sub(cold_start.1);
        let cold_core_bytes = cold_core_bytes.saturating_sub(cold_start.2);
        let queries = diagnostics.queries.max(1) as u64;
        eprintln!(
            "[ex-split] span_clusters={split_clusters} store_clusters={store_clusters} \n\
             ex_dot_hits={hits} ex_dot_misses={misses} \n\
             cold_core_bytes={cold_core_bytes} cold_ex_bytes={cold_ex_bytes} \n\
             cold_ranges={cold_ranges} cold_ex_kb_per_query={:.1} cold_core_kb_per_query={:.1}",
            cold_ex_bytes as f64 / 1024.0 / queries as f64,
            cold_core_bytes as f64 / 1024.0 / queries as f64
        );
        eprintln!(
            "[batch-refine] queries={} refinements={} candidates={} block_reads={} ref_per_query={:.1}",
            diagnostics.queries,
            diagnostics.refinements,
            diagnostics.candidates,
            diagnostics.block_reads,
            diagnostics.refinements as f64 / diagnostics.queries.max(1) as f64,
        );
        eprintln!(
            "[cold-refine] positions={} refined={} bytes={} kb_per_query={:.1}",
            diagnostics.cold_positions,
            diagnostics.cold_refined,
            diagnostics.cold_bytes,
            diagnostics.cold_bytes as f64 / 1024.0 / diagnostics.queries.max(1) as f64,
        );
        eprintln!(
            "[batch-time] clusters={} load_ms={:.1} scan_ms={:.1}",
            diagnostics.cluster_visits,
            t_load.as_secs_f64() * 1000.0,
            t_scan.as_secs_f64() * 1000.0
        );
    }
    let results = slots
        .into_iter()
        .map(|slot| {
            if let Some(error) = slot.error {
                return Err(error);
            }
            let query = slot.prepared.unwrap();
            let mut candidates: Vec<_> = query
                .heap
                .into_sorted_vec()
                .into_iter()
                .map(|entry| entry.candidate)
                .collect();
            match selector.metric {
                Metric::L2 => {
                    candidates.sort_by(|a, b| a.distance.total_cmp(&b.distance))
                }
                Metric::InnerProduct => {
                    candidates.sort_by(|a, b| b.score.total_cmp(&a.score))
                }
            }
            Ok(candidates
                .into_iter()
                .map(|candidate| SearchResult {
                    id: candidate.id,
                    version: candidate.version,
                    birth_version: candidate.birth_version,
                    score: match selector.metric {
                        Metric::L2 => candidate.distance,
                        Metric::InnerProduct => candidate.score,
                    },
                })
                .collect())
        })
        .collect();
    BatchSearchOutput {
        results,
        diagnostics,
    }
}

#[derive(Clone, Copy)]
struct ProbeConstants {
    query: usize,
    g_add: f32,
    g_error: f32,
    dot_centroid: f32,
}

fn lut_view(query: &QueryPrecomputed) -> FastScanLutView<'_> {
    if let Some(lut) = &query.lut_highacc {
        FastScanLutView::HighAcc {
            lut_low8: &lut.lut_low8,
            lut_high8: &lut.lut_high8,
            delta: lut.delta,
            sum_vl_lut: lut.sum_vl_lut,
        }
    } else {
        let lut = query.lut.as_ref().expect("batch query LUT was prepared");
        FastScanLutView::Regular {
            lut_i8: &lut.lut_i8,
            delta: lut.delta,
            sum_vl_lut: lut.sum_vl_lut,
        }
    }
}

/// Collected cold-cluster candidate plan: per-query lane masks plus the union
/// of candidate vector positions to fetch in one fused range call.
struct ColdPlan {
    masks: Vec<Vec<(usize, u32)>>,
    positions: Vec<usize>,
}

struct PendingCold {
    position: usize,
    query_ids: Vec<usize>,
    cold: Arc<crate::rabitq::segment::ColdExSource>,
    plan: ColdPlan,
}

const COLD_GROUP: usize = 8;

fn cold_probes(
    index: &IvfRabitqIndex,
    cluster: &ClusterData,
    slots: &[QuerySlot],
    query_ids: &[usize],
) -> Vec<ProbeConstants> {
    query_ids
        .iter()
        .map(|&query| {
            let rotated = &slots[query]
                .prepared
                .as_ref()
                .unwrap()
                .precomputed
                .rotated_query;
            let centroid_distance = l2_distance_sqr(rotated, &cluster.centroid);
            let dot_centroid = dot(rotated, &cluster.centroid);
            ProbeConstants {
                query,
                g_add: match index.metric {
                    Metric::L2 => centroid_distance,
                    Metric::InnerProduct => -dot_centroid,
                },
                g_error: centroid_distance.sqrt(),
                dot_centroid,
            }
        })
        .collect()
}

/// Phase A for one cold cluster: scan binary codes, seed safe upper bounds and
/// collect candidate lanes/positions without touching object storage.
fn collect_cold_plan(
    index: &IvfRabitqIndex,
    cluster: &ClusterData,
    invalid: &InvalidMask,
    query_ids: &[usize],
    slots: &mut [QuerySlot],
    top_k: usize,
    cancel: Option<&AtomicBool>,
    filter: Option<KeyFilter<'_>>,
    prepared_mask: Option<&super::PreparedClusterMask>,
    diagnostics: &mut BatchSearchDiagnostics,
) -> Result<ColdPlan, RabitqError> {
    let probes = cold_probes(index, cluster, slots, query_ids);
    let batch_size = simd::FASTSCAN_BATCH_SIZE;
    let mut masks: Vec<Vec<(usize, u32)>> = vec![Vec::new(); probes.len()];
    let mut positions: Vec<usize> = Vec::new();
    let mut seen: std::collections::HashSet<usize> = std::collections::HashSet::new();
    for batch_idx in 0..cluster.num_vectors.div_ceil(batch_size) {
        if is_cancelled(cancel) {
            return Err(cancelled_error());
        }
        let start = batch_idx * batch_size;
        let actual = (cluster.num_vectors - start).min(batch_size);
        let live = u32::MAX >> (batch_size - actual);
        let request = prepared_mask.map_or_else(
            || {
                filter.map_or(u32::MAX, |filter| {
                    filter.lane_mask(&cluster.ids[start..start + actual])
                })
            },
            |mask| !mask.deny[batch_idx],
        );
        let valid = live & !invalid.lane_mask(batch_idx) & request;
        if valid == 0 {
            continue;
        }
        let codes = cluster.batch_bin_codes(batch_idx);
        let f_add = cluster.batch_f_add(batch_idx);
        let f_rescale = cluster.batch_f_rescale(batch_idx);
        let f_error = cluster.batch_f_error(batch_idx);
        diagnostics.block_reads += 1;
        diagnostics.shared_block_reuses += probes.len().saturating_sub(1);
        for (probe_index, probe) in probes.iter().enumerate() {
            let mut ip = [0.0; simd::FASTSCAN_BATCH_SIZE];
            let mut estimates = [0.0; simd::FASTSCAN_BATCH_SIZE];
            let mut bounds = [0.0; simd::FASTSCAN_BATCH_SIZE];
            {
                let precomputed = &slots[probe.query]
                    .prepared
                    .as_ref()
                    .unwrap()
                    .precomputed;
                compute_fastscan_batch(
                    lut_view(precomputed),
                    codes,
                    index.padded_dim,
                    f_add,
                    f_rescale,
                    f_error,
                    probe.g_add,
                    probe.g_error,
                    precomputed.k1x_sum_q,
                    &mut ip,
                    &mut estimates,
                    &mut bounds,
                );
            }
            diagnostics.query_block_evaluations += 1;
            {
                let slot = &mut slots[probe.query];
                for lane in 0..simd::FASTSCAN_BATCH_SIZE {
                    if valid & (1 << lane) == 0 || !estimates[lane].is_finite() {
                        continue;
                    }
                    let upper = 2.0 * estimates[lane] - bounds[lane];
                    slot.seed_upper_bound(upper, top_k);
                }
            }
            let slot = &slots[probe.query];
            let heap_threshold = match slot.prepared.as_ref() {
                Some(prepared) if prepared.heap.len() >= top_k => {
                    prepared.heap.peek().unwrap().candidate.distance
                }
                _ => f32::INFINITY,
            };
            let threshold =
                heap_threshold.min(slot.upper_threshold(top_k).unwrap_or(f32::INFINITY));
            let fallback = -(probe.dot_centroid
                + slots[probe.query]
                    .prepared
                    .as_ref()
                    .unwrap()
                    .precomputed
                    .query_norm);
            let mask = simd::sanitized_lower_bound_mask_32_for_dim(
                &bounds,
                threshold,
                index.metric,
                fallback,
                index.padded_dim,
            ) & valid;
            if mask != 0 {
                let mut rest = mask;
                while rest != 0 {
                    let lane = rest.trailing_zeros() as usize;
                    rest &= rest - 1;
                    if seen.insert(start + lane) {
                        positions.push(start + lane);
                    }
                }
                masks[probe_index].push((batch_idx, mask));
            }
        }
    }
    Ok(ColdPlan { masks, positions })
}

/// Phase B: recompute the fastscan values for the recorded masks and refine
/// with the fetched ex payloads.
fn refine_cold_plan(
    index: &IvfRabitqIndex,
    cluster: &ClusterData,
    query_ids: &[usize],
    plan: &ColdPlan,
    fetched: &std::collections::HashMap<usize, Vec<u8>>,
    slots: &mut [QuerySlot],
    top_k: usize,
    cancel: Option<&AtomicBool>,
    diagnostics: &mut BatchSearchDiagnostics,
) -> bool {
    let probes = cold_probes(index, cluster, slots, query_ids);
    let batch_size = simd::FASTSCAN_BATCH_SIZE;
    for (probe_index, entries) in plan.masks.iter().enumerate() {
        let probe = &probes[probe_index];
        for (batch_idx, mask) in entries {
            if is_cancelled(cancel) {
                return false;
            }
            let start = batch_idx * batch_size;
            let codes = cluster.batch_bin_codes(*batch_idx);
            let f_add = cluster.batch_f_add(*batch_idx);
            let f_rescale = cluster.batch_f_rescale(*batch_idx);
            let f_error = cluster.batch_f_error(*batch_idx);
            let mut ip = [0.0; simd::FASTSCAN_BATCH_SIZE];
            let mut estimates = [0.0; simd::FASTSCAN_BATCH_SIZE];
            let mut bounds = [0.0; simd::FASTSCAN_BATCH_SIZE];
            let query = slots[probe.query].prepared.as_mut().unwrap();
            let precomputed = &query.precomputed;
            compute_fastscan_batch(
                lut_view(precomputed),
                codes,
                index.padded_dim,
                f_add,
                f_rescale,
                f_error,
                probe.g_add,
                probe.g_error,
                precomputed.k1x_sum_q,
                &mut ip,
                &mut estimates,
                &mut bounds,
            );
            let mut rest = *mask;
            while rest != 0 {
                let lane = rest.trailing_zeros() as usize;
                rest &= rest - 1;
                let position = start + lane;
                let Some(ex_bytes) = fetched.get(&position) else {
                    let message = format!(
                        "cold v2 ex payload missing for position {position} after a successful fused fetch"
                    );
                    for &index in query_ids {
                        slots[index]
                            .fail(RabitqError::Io(message.clone()));
                    }
                    return false;
                };
                let ex_dot = (index.ip_func)(
                    &precomputed.rotated_query,
                    ex_bytes,
                    index.padded_dim,
                    index.ex_bits,
                );
                diagnostics.refinements += 1;
                diagnostics.cold_refined += 1;
                let total_term =
                    precomputed.binary_scale * ip[lane] + ex_dot + precomputed.kbx_sum_q;
                let mut distance = cluster.f_add_ex[position]
                    + probe.g_add
                    + cluster.f_rescale_ex[position] * total_term;
                if !distance.is_finite() {
                    continue;
                }
                if index.metric == Metric::L2 {
                    distance = distance.max(0.0);
                }
                diagnostics.candidates += 1;
                push_top_k(
                    &mut query.heap,
                    top_k,
                    HeapCandidate {
                        id: cluster.ids[position].clone(),
                        version: cluster.ids_version[position],
                        birth_version: cluster.ids_birth[position],
                        distance,
                        score: match index.metric {
                            Metric::L2 => distance,
                            Metric::InnerProduct => -distance,
                        },
                    },
                );
            }
        }
    }
    true
}

/// Fetch all pending plans with one fused range call per pack object, then
/// refine each cluster. Errors are surfaced to every affected query.
fn flush_pending_cold<S: BatchClusterSource>(
    source: &S,
    pending: &mut Vec<PendingCold>,
    slots: &mut [QuerySlot],
    top_k: usize,
    cancel: Option<&AtomicBool>,
    diagnostics: &mut BatchSearchDiagnostics,
) -> bool {
    if pending.is_empty() {
        return true;
    }
    let index = source.selector();
    let requests: Vec<_> = pending
        .iter()
        .map(|pending| (Arc::clone(&pending.cold), pending.plan.positions.clone()))
        .collect();
    let handle = pending[0].cold.handle.clone();
    let fetched = crate::rabitq::segment::block_on_future(
        &handle,
        crate::rabitq::segment::fetch_cold_many(&requests),
    );
    let mut maps = match fetched {
        Ok(maps) => maps,
        Err(error) => {
            let message = error.to_string();
            for item in pending.iter() {
                for &query in &item.query_ids {
                    slots[query].fail(RabitqError::Io(message.clone()));
                }
            }
            pending.clear();
            return false;
        }
    };
    for (position_index, item) in pending.iter().enumerate() {
        let Some(map) = maps.get_mut(position_index) else {
            continue;
        };
        let cold = Arc::clone(&item.cold);
        let bytes = item.plan.positions.len();
        diagnostics.cold_positions += bytes;
        diagnostics.cold_bytes += bytes * cold.stride as usize;
        let view = match source.cluster(item.position, cancel, diagnostics) {
            Ok(view) => view,
            Err(error) => {
                let message = error.to_string();
                for &query in &item.query_ids {
                    slots[query].fail(RabitqError::Io(format!(
                        "cold v2 cluster reload failed: cluster_position={} error={message}",
                        item.position
                    )));
                }
                continue;
            }
        };
        if !refine_cold_plan(
            index,
            view.data(),
            &item.query_ids,
            &item.plan,
            map,
            slots,
            top_k,
            cancel,
            diagnostics,
        ) {
            pending.clear();
            return false;
        }
    }
    pending.clear();
    true
}

#[allow(clippy::too_many_arguments)]
fn scan_cluster_block_major(
    index: &IvfRabitqIndex,
    cluster: &ClusterData,
    invalid: &InvalidMask,
    query_ids: &[usize],
    slots: &mut [QuerySlot],
    top_k: usize,
    cancel: Option<&AtomicBool>,
    filter: Option<KeyFilter<'_>>,
    prepared_mask: Option<&super::PreparedClusterMask>,
    diagnostics: &mut BatchSearchDiagnostics,
) -> bool {
    let probes: Vec<_> = query_ids
        .iter()
        .map(|&query| {
            let rotated = &slots[query]
                .prepared
                .as_ref()
                .unwrap()
                .precomputed
                .rotated_query;
            let centroid_distance = l2_distance_sqr(rotated, &cluster.centroid);
            let dot_centroid = dot(rotated, &cluster.centroid);
            ProbeConstants {
                query,
                g_add: match index.metric {
                    Metric::L2 => centroid_distance,
                    Metric::InnerProduct => -dot_centroid,
                },
                g_error: centroid_distance.sqrt(),
                dot_centroid,
            }
        })
        .collect();
    for batch_idx in 0..cluster.num_vectors.div_ceil(simd::FASTSCAN_BATCH_SIZE) {
        if is_cancelled(cancel) {
            return false;
        }
        let start = batch_idx * simd::FASTSCAN_BATCH_SIZE;
        let actual = (cluster.num_vectors - start).min(simd::FASTSCAN_BATCH_SIZE);
        let live = u32::MAX >> (simd::FASTSCAN_BATCH_SIZE - actual);
        let request = prepared_mask.map_or_else(
            || {
                filter.map_or(u32::MAX, |filter| {
                    filter.lane_mask(&cluster.ids[start..start + actual])
                })
            },
            |mask| !mask.deny[batch_idx],
        );
        let valid = live & !invalid.lane_mask(batch_idx) & request;
        if valid == 0 {
            continue;
        }
        // These zero-copy views are obtained once for all ready queries. Keep
        // the block outermost so code/parameter cache lines stay hot across LUTs.
        let codes = cluster.batch_bin_codes(batch_idx);
        let f_add = cluster.batch_f_add(batch_idx);
        let f_rescale = cluster.batch_f_rescale(batch_idx);
        let f_error = cluster.batch_f_error(batch_idx);
        diagnostics.block_reads += 1;
        diagnostics.shared_block_reuses += probes.len().saturating_sub(1);
        for probe in &probes {
            if is_cancelled(cancel) {
                return false;
            }
            let query = slots[probe.query].prepared.as_mut().unwrap();
            let precomputed = &query.precomputed;
            let mut ip = [0.0; simd::FASTSCAN_BATCH_SIZE];
            let mut estimates = [0.0; simd::FASTSCAN_BATCH_SIZE];
            let mut bounds = [0.0; simd::FASTSCAN_BATCH_SIZE];
            compute_fastscan_batch(
                lut_view(precomputed),
                codes,
                index.padded_dim,
                f_add,
                f_rescale,
                f_error,
                probe.g_add,
                probe.g_error,
                precomputed.k1x_sum_q,
                &mut ip,
                &mut estimates,
                &mut bounds,
            );
            diagnostics.query_block_evaluations += 1;
            let threshold = if query.heap.len() < top_k {
                f32::INFINITY
            } else {
                query.heap.peek().unwrap().candidate.distance
            };
            let fallback = -(probe.dot_centroid + precomputed.query_norm);
            let mut mask = simd::sanitized_lower_bound_mask_32_for_dim(
                &bounds,
                threshold,
                index.metric,
                fallback,
                index.padded_dim,
            ) & valid;
            while mask != 0 {
                let lane = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let position = start + lane;
                let mut distance = estimates[lane];
                if index.ex_bits > 0
                    && let Some(ex_dot) = cluster.ex_dot(
                        position,
                        &precomputed.rotated_query,
                        index.padded_dim,
                        index.ip_func,
                        index.ex_bits,
                    )
                {
                    diagnostics.refinements += 1;
                    let total_term =
                        precomputed.binary_scale * ip[lane] + ex_dot + precomputed.kbx_sum_q;
                    distance = cluster.f_add_ex[position]
                        + probe.g_add
                        + cluster.f_rescale_ex[position] * total_term;
                }
                if !distance.is_finite() {
                    continue;
                }
                if index.metric == Metric::L2 {
                    distance = distance.max(0.0);
                }
                diagnostics.candidates += 1;
                push_top_k(
                    &mut query.heap,
                    top_k,
                    HeapCandidate {
                        id: cluster.ids[position].clone(),
                        version: cluster.ids_version[position],
                        birth_version: cluster.ids_birth[position],
                        distance,
                        score: match index.metric {
                            Metric::L2 => distance,
                            Metric::InnerProduct => -distance,
                        },
                    },
                );
            }
        }
    }
    // Unpack pending binary codes once per vector, rather than once per query.
    for (row, (id, vector)) in cluster
        .pending_ids
        .iter()
        .zip(&cluster.pending_vectors)
        .enumerate()
    {
        if is_cancelled(cancel) {
            return false;
        }
        let permitted = prepared_mask.map_or_else(
            || filter.is_none_or(|filter| filter.permits(id)),
            |mask| mask.permits(cluster.num_vectors + row),
        );
        if !permitted {
            continue;
        }
        let binary = vector.unpack_binary_code();
        diagnostics.pending_vector_reads += 1;
        for probe in &probes {
            let query = slots[probe.query].prepared.as_mut().unwrap();
            let precomputed = &query.precomputed;
            let binary_dot = binary
                .iter()
                .zip(&precomputed.rotated_query)
                .fold(0.0, |sum, (&bit, &value)| sum + bit as f32 * value);
            let mut distance = vector.f_add
                + probe.g_add
                + vector.f_rescale * (binary_dot + precomputed.k1x_sum_q);
            if index.ex_bits > 0 {
                diagnostics.refinements += 1;
                let ex_dot = (index.ip_func)(
                    &precomputed.rotated_query,
                    &vector.ex_code_packed,
                    index.padded_dim,
                    index.ex_bits,
                );
                let term = precomputed.binary_scale * binary_dot
                    + ex_dot
                    + precomputed.kbx_sum_q;
                distance = vector.f_add_ex + probe.g_add + vector.f_rescale_ex * term;
            }
            if !distance.is_finite() {
                continue;
            }
            if index.metric == Metric::L2 {
                distance = distance.max(0.0);
            }
            diagnostics.candidates += 1;
            push_top_k(
                &mut query.heap,
                top_k,
                HeapCandidate {
                    id: id.clone(),
                    version: u32::MAX,
                    birth_version: u64::MAX,
                    distance,
                    score: match index.metric {
                        Metric::L2 => distance,
                        Metric::InnerProduct => -distance,
                    },
                },
            );
        }
    }
    !is_cancelled(cancel)
}
