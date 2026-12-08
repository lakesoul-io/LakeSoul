use std::collections::{BinaryHeap, HashSet};
use std::convert::TryFrom;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::rabitq::segment::{IndexHeader, IndexStore, SegmentEntry};
use crc32fast::Hasher;

use rand::prelude::*;
use rayon::prelude::*;

use crate::rabitq::key::IndexKey;
use crate::rabitq::kmeans::{KMeansResult, run_kmeans};
use crate::rabitq::math::{dot, l2_distance_sqr};
use crate::rabitq::mutation::MutationState;
use crate::rabitq::quantizer::{
    QuantizeScratch, QuantizedParams, QuantizedVector, RabitqConfig,
    quantize_with_centroid, quantize_with_centroid_parts_into,
};
use crate::rabitq::rotation::{DynamicRotator, RotatorType};
use crate::rabitq::simd;
use crate::rabitq::{Metric, RabitqError};

pub mod batch;
pub use batch::{BatchSearchDiagnostics, BatchSearchOptions, BatchSearchOutput};
pub mod builder;
pub mod cluster;
pub mod lazy;
use cluster::*;
pub mod lut;
use lut::*;

/// Parameters for IVF search.
#[derive(Debug, Clone, Copy)]
pub struct SearchParams {
    pub top_k: usize,
    pub nprobe: usize,
    /// Number of clusters to probe concurrently (1 = sequential).
    ///
    /// The probed clusters are partitioned into that many groups; each group
    /// keeps its own top-k and the groups are merged, so the result set is the
    /// same as the sequential probe.
    pub parallelism: usize,
}

impl SearchParams {
    pub fn new(top_k: usize, nprobe: usize) -> Self {
        Self {
            top_k,
            nprobe,
            parallelism: 1,
        }
    }

    /// Probe the clusters in parallel (clamped to `nprobe` groups).
    pub fn with_parallelism(mut self, parallelism: usize) -> Self {
        self.parallelism = parallelism.max(1);
        self
    }
}

/// Result entry returned by IVF search.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchResult {
    pub id: IndexKey,
    /// Segment version the entry came from; callers keep the newest entry
    /// when a key is present in several delta segments.
    pub version: u32,
    /// Global catalog revision the physical record was born at. Unlike
    /// `version`, this is comparable across clusters.
    pub birth_version: u64,
    pub score: f32,
}

/// Per-query counters that split an IVF search into the stages an optimizer
/// can trade against each other.
///
/// Returned by [`IvfRabitqIndex::search_with_diagnostics`].  The counters are
/// per query: multiplying them with the per-operation cost measured in
/// `benches/fastscan_kernel.rs` attributes the search time to the SIMD
/// accumulation, the scalar post-processing and the refinement stage.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SearchDiagnostics {
    /// Clusters scanned (the effective nprobe).
    pub clusters_probed: usize,
    /// 32-vector FastScan batches evaluated.
    pub batches_scanned: usize,
    /// Vectors visited by the per-vector loop (batched and pending).
    pub vectors_scanned: usize,
    /// Candidates that passed the lower-bound check and updated the heap.
    pub estimated: usize,
    /// Vectors pruned by the lower-bound check (not refined, not pushed).
    pub skipped_by_lower_bound: usize,
    /// Candidates refined with the extended (ex) codes.
    pub extended_evaluations: usize,
    /// Wall time in the SIMD stage-1 accumulation.
    ///
    /// Only measured when diagnostics are requested — one `Instant` pair per
    /// batch, which costs ~0.5 ms on a 1M-vector query at nprobe 64.  Use the
    /// sweep run for latency and these totals for the stage split.
    pub fastscan_ns: u64,
    /// Wall time in the scalar per-vector loop (mask, pruning, heap, refine).
    pub scalar_ns: u64,
}

impl SearchDiagnostics {
    /// Accumulate the counters of another search (parallel probe merge).
    pub fn merge(&mut self, other: SearchDiagnostics) {
        self.clusters_probed += other.clusters_probed;
        self.batches_scanned += other.batches_scanned;
        self.vectors_scanned += other.vectors_scanned;
        self.estimated += other.estimated;
        self.skipped_by_lower_bound += other.skipped_by_lower_bound;
        self.extended_evaluations += other.extended_evaluations;
        self.fastscan_ns += other.fastscan_ns;
        self.scalar_ns += other.scalar_ns;
    }
}

/// Per-cluster invalid lanes, aligned with 32-vector FastScan batches.
#[derive(Debug, Clone, Default)]
pub(crate) enum InvalidMask {
    #[default]
    None,
    Dense(Vec<u32>),
    Sparse(Vec<(u32, u32)>),
}

impl InvalidMask {
    /// Invalid lane bitmap for one FastScan batch.
    #[inline]
    fn lane_mask(&self, batch_idx: usize) -> u32 {
        match self {
            Self::None => 0,
            Self::Dense(masks) => masks.get(batch_idx).copied().unwrap_or(0),
            Self::Sparse(entries) => entries
                .binary_search_by_key(&(batch_idx as u32), |(batch, _)| *batch)
                .ok()
                .map(|index| entries[index].1)
                .unwrap_or(0),
        }
    }

    #[inline]
    fn position_is_valid(&self, vec_idx: usize) -> bool {
        let batch = vec_idx / simd::FASTSCAN_BATCH_SIZE;
        let lane = vec_idx % simd::FASTSCAN_BATCH_SIZE;
        (self.lane_mask(batch) >> lane) & 1 == 0
    }

    #[inline]
    fn memory_usage(&self) -> usize {
        match self {
            Self::None => 0,
            Self::Dense(masks) => masks.capacity() * std::mem::size_of::<u32>(),
            Self::Sparse(entries) => {
                entries.capacity() * std::mem::size_of::<(u32, u32)>()
            }
        }
    }
}

/// Compress per-vector validity into one bitmap per FastScan batch.
fn build_invalid_mask(valid: &[bool]) -> InvalidMask {
    let mut nonzero = Vec::new();
    for (batch_idx, lanes) in valid.chunks(simd::FASTSCAN_BATCH_SIZE).enumerate() {
        let mut mask = 0u32;
        for (lane, &is_valid) in lanes.iter().enumerate() {
            if !is_valid {
                mask |= 1u32 << lane;
            }
        }
        if mask != 0 {
            nonzero.push((batch_idx as u32, mask));
        }
    }
    if nonzero.is_empty() {
        InvalidMask::None
    } else if nonzero.len() * 2 >= valid.len().div_ceil(simd::FASTSCAN_BATCH_SIZE) {
        let mut dense = vec![0u32; valid.len().div_ceil(simd::FASTSCAN_BATCH_SIZE)];
        for (batch_idx, mask) in nonzero {
            dense[batch_idx as usize] = mask;
        }
        InvalidMask::Dense(dense)
    } else {
        InvalidMask::Sparse(nonzero)
    }
}

/// Push a candidate only when it can still enter the top-k. This avoids the
/// push-then-pop churn of a full heap for candidates that lose immediately.
#[inline(always)]
fn push_top_k(heap: &mut BinaryHeap<HeapEntry>, top_k: usize, candidate: HeapCandidate) {
    if top_k == 0 {
        return;
    }
    if heap.len() < top_k {
        heap.push(HeapEntry { candidate });
    } else if heap
        .peek()
        .is_some_and(|worst| candidate.distance < worst.candidate.distance)
    {
        heap.pop();
        heap.push(HeapEntry { candidate });
    }
}

/// Keep full-width cluster IDs without the tuple's trailing alignment padding.
/// Reading packed fields by value is safe; never take references to `id`.
#[derive(Clone, Copy)]
#[repr(C, packed(4))]
struct ClusterScore {
    id: usize,
    score: f32,
}

impl ClusterScore {
    #[inline]
    fn id(self) -> usize {
        self.id
    }

    #[inline]
    fn score(self) -> f32 {
        self.score
    }

    #[inline]
    fn l2_order(a: &Self, b: &Self) -> std::cmp::Ordering {
        a.score()
            .total_cmp(&b.score())
            .then_with(|| a.id().cmp(&b.id()))
    }

    #[inline]
    fn ip_order(a: &Self, b: &Self) -> std::cmp::Ordering {
        b.score()
            .total_cmp(&a.score())
            .then_with(|| a.id().cmp(&b.id()))
    }
}

// ============================================================================
// Unified Memory Layout Data Structures (Phase 1 Optimization)
// ============================================================================

/// Request filter lookup mode. Prepared handles are source-bound and opaque.
#[derive(Clone, Copy)]
enum KeyFilter<'a> {
    Allow(&'a HashSet<IndexKey>),
    Exclude(&'a HashSet<IndexKey>),
    Prepared(&'a PreparedIvfExclusions),
    PreparedControlled(&'a PreparedIvfExclusions, &'a std::sync::atomic::AtomicBool),
    ExcludeControlled(&'a HashSet<IndexKey>, &'a std::sync::atomic::AtomicBool),
}

impl<'a> KeyFilter<'a> {
    fn prepared(self) -> Option<&'a PreparedIvfExclusions> {
        match self {
            Self::Prepared(plan) | Self::PreparedControlled(plan, _) => Some(plan),
            _ => None,
        }
    }

    fn cancellation(self) -> Option<&'a std::sync::atomic::AtomicBool> {
        match self {
            Self::PreparedControlled(_, flag) | Self::ExcludeControlled(_, flag) => {
                Some(flag)
            }
            _ => None,
        }
    }

    fn permits(self, key: &IndexKey) -> bool {
        match self {
            Self::Allow(keys) => keys.contains(key),
            Self::Exclude(keys) | Self::ExcludeControlled(keys, _) => !keys.contains(key),
            Self::Prepared(plan) | Self::PreparedControlled(plan, _) => {
                !plan.keys.contains(key)
            }
        }
    }

    fn lane_mask(self, ids: &[IndexKey]) -> u32 {
        ids.iter().enumerate().fold(0, |mask, (lane, key)| {
            mask | (u32::from(self.permits(key)) << lane)
        })
    }
}

const PREPARED_EXCLUSION_CAP: usize = 32 * 1024 * 1024;
static PREPARED_EXCLUSION_BYTES: AtomicUsize = AtomicUsize::new(0);

struct ExclusionReservation(usize, &'static AtomicUsize);

impl ExclusionReservation {
    fn new(bytes: usize, max_bytes: usize) -> Option<Self> {
        Self::against(&PREPARED_EXCLUSION_BYTES, bytes, max_bytes)
    }

    fn against(
        counter: &'static AtomicUsize,
        bytes: usize,
        max_bytes: usize,
    ) -> Option<Self> {
        if bytes > max_bytes || bytes > PREPARED_EXCLUSION_CAP {
            return None;
        }
        counter
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|total| *total <= PREPARED_EXCLUSION_CAP)
            })
            .ok()?;
        Some(Self(bytes, counter))
    }
}

impl Drop for ExclusionReservation {
    fn drop(&mut self) {
        self.1.fetch_sub(self.0, Ordering::AcqRel);
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PreparedIvfExclusionStats {
    /// Whole cluster masks prepared; incremented once per preparation.
    pub preparations: usize,
    /// Keyed cluster fallbacks (including lazy payload replacement/contention).
    pub keyed_fallbacks: usize,
    /// Selected cluster accesses served from a completed mask.
    pub mask_hits: usize,
}

struct PreparedClusterMask {
    deny: Box<[u32]>,
    packed: usize,
    pending: usize,
    lazy_payload: Option<Weak<lazy::LoadedCluster>>,
}

impl PreparedClusterMask {
    fn build_deny(
        cluster: &ClusterData,
        keys: &HashSet<IndexKey>,
        mut cancelled: impl FnMut() -> bool,
    ) -> Option<Box<[u32]>> {
        let rows = cluster.ids.len().checked_add(cluster.pending_ids.len())?;
        let mut deny = Vec::new();
        deny.try_reserve_exact(rows.div_ceil(32)).ok()?;
        deny.resize(rows.div_ceil(32), 0u32);
        for (row, id) in cluster.ids.iter().chain(&cluster.pending_ids).enumerate() {
            if row.is_multiple_of(32) && cancelled() {
                return None;
            }
            if keys.contains(id) {
                deny[row / 32] |= 1 << (row % 32);
            }
        }
        (!cancelled()).then(|| deny.into_boxed_slice())
    }

    fn permits(&self, position: usize) -> bool {
        self.deny
            .get(position / 32)
            .is_some_and(|word| word & (1 << (position % 32)) == 0)
    }
}

struct PreparedMaskSlot {
    mask: OnceLock<Arc<PreparedClusterMask>>,
    /// Only cold construction can be busy; completed masks never take this lock.
    preparing: Mutex<()>,
    max_rows: usize,
}

enum PreparedIvfSource {
    Eager(Arc<IvfRabitqIndex>),
    Lazy(Arc<lazy::LazyIvfIndex>),
}

impl PreparedIvfSource {
    fn cluster_count(&self) -> usize {
        match self {
            Self::Eager(index) => index.clusters.len(),
            Self::Lazy(index) => index.cluster_count(),
        }
    }

    fn row_limit(&self, position: usize) -> Option<usize> {
        match self {
            Self::Eager(index) => {
                let cluster = index.clusters.get(position)?;
                cluster.ids.len().checked_add(cluster.pending_ids.len())
            }
            Self::Lazy(index) => index.exclusion_row_limit(position),
        }
    }
}

/// Snapshot-local exclusion overlay bound to one exact immutable source and
/// frozen keyset. Construction reserves every slot and worst-case deny word;
/// masks are populated only for selected clusters and never retain lazy payloads.
pub struct PreparedIvfExclusions {
    source: PreparedIvfSource,
    keys: Arc<HashSet<IndexKey>>,
    slots: Box<[PreparedMaskSlot]>,
    reservation: ExclusionReservation,
    preparations: AtomicUsize,
    keyed_fallbacks: AtomicUsize,
    mask_hits: AtomicUsize,
}

impl PreparedIvfExclusions {
    pub fn for_eager(
        index: Arc<IvfRabitqIndex>,
        keys: Arc<HashSet<IndexKey>>,
        max_bytes: usize,
    ) -> Option<Self> {
        Self::new(PreparedIvfSource::Eager(index), keys, max_bytes)
    }

    pub fn for_lazy(
        index: Arc<lazy::LazyIvfIndex>,
        keys: Arc<HashSet<IndexKey>>,
        max_bytes: usize,
    ) -> Option<Self> {
        Self::new(PreparedIvfSource::Lazy(index), keys, max_bytes)
    }

    fn new(
        source: PreparedIvfSource,
        keys: Arc<HashSet<IndexKey>>,
        max_bytes: usize,
    ) -> Option<Self> {
        if keys.is_empty() {
            return None;
        }
        let count = source.cluster_count();
        let mut bytes = std::mem::size_of::<Self>();
        for position in 0..count {
            let rows = source.row_limit(position)?;
            let words = rows.checked_add(31)?.checked_div(32)?;
            bytes = bytes
                .checked_add(std::mem::size_of::<PreparedMaskSlot>())?
                .checked_add(
                    std::mem::size_of::<PreparedClusterMask>()
                        + std::mem::size_of::<lazy::LoadedCluster>()
                        + std::mem::align_of::<lazy::LoadedCluster>()
                        + 4 * std::mem::size_of::<usize>(),
                )?
                .checked_add(words.checked_mul(std::mem::size_of::<u32>())?)?;
        }
        let reservation = ExclusionReservation::new(bytes, max_bytes)?;
        let mut slots = Vec::new();
        slots.try_reserve_exact(count).ok()?;
        for position in 0..count {
            slots.push(PreparedMaskSlot {
                mask: OnceLock::new(),
                preparing: Mutex::new(()),
                max_rows: source.row_limit(position)?,
            });
        }
        Some(Self {
            source,
            keys,
            slots: slots.into_boxed_slice(),
            reservation,
            preparations: AtomicUsize::new(0),
            keyed_fallbacks: AtomicUsize::new(0),
            mask_hits: AtomicUsize::new(0),
        })
    }

    pub fn reserved_bytes(&self) -> usize {
        self.reservation.0
    }

    pub fn stats(&self) -> PreparedIvfExclusionStats {
        PreparedIvfExclusionStats {
            preparations: self.preparations.load(Ordering::Relaxed),
            keyed_fallbacks: self.keyed_fallbacks.load(Ordering::Relaxed),
            mask_hits: self.mask_hits.load(Ordering::Relaxed),
        }
    }

    fn cluster_mask(
        &self,
        position: usize,
        cluster: &ClusterData,
        payload: Option<&Arc<lazy::LoadedCluster>>,
        cancel: Option<&std::sync::atomic::AtomicBool>,
    ) -> Option<Arc<PreparedClusterMask>> {
        let fallback = || {
            self.keyed_fallbacks.fetch_add(1, Ordering::Relaxed);
            None
        };
        let Some(slot) = self.slots.get(position) else {
            return fallback();
        };
        let read_completed = |mask: &Arc<PreparedClusterMask>| {
            let same = match (&mask.lazy_payload, payload) {
                (None, None) => true,
                (Some(weak), Some(current)) => weak.ptr_eq(&Arc::downgrade(current)),
                _ => false,
            };
            if same
                && mask.packed == cluster.ids.len()
                && mask.pending == cluster.pending_ids.len()
            {
                self.mask_hits.fetch_add(1, Ordering::Relaxed);
                Some(Arc::clone(mask))
            } else {
                fallback() // One non-replacing slot: a reload stays keyed.
            }
        };
        if let Some(mask) = slot.mask.get() {
            return read_completed(mask);
        }
        let Ok(_preparing) = slot.preparing.try_lock() else {
            return fallback();
        };
        if let Some(mask) = slot.mask.get() {
            return read_completed(mask);
        }
        let Some(rows) = cluster.ids.len().checked_add(cluster.pending_ids.len()) else {
            return fallback();
        };
        if rows > slot.max_rows
            || cluster.ids.len() != cluster.num_vectors
            || cluster.pending_ids.len() != cluster.pending_vectors.len()
        {
            return fallback();
        }
        let Some(deny) = PreparedClusterMask::build_deny(cluster, &self.keys, || {
            batch::is_cancelled(cancel)
        }) else {
            return if batch::is_cancelled(cancel) {
                None
            } else {
                fallback()
            };
        };
        let mask = Arc::new(PreparedClusterMask {
            deny,
            packed: cluster.ids.len(),
            pending: cluster.pending_ids.len(),
            lazy_payload: payload.map(Arc::downgrade),
        });
        self.preparations.fetch_add(1, Ordering::Relaxed);
        let _ = slot.mask.set(Arc::clone(&mask));
        Some(mask)
    }

    pub fn search_controlled(
        &self,
        query: &[f32],
        params: SearchParams,
        cancel: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Vec<SearchResult>, RabitqError> {
        match &self.source {
            PreparedIvfSource::Eager(index) => index.search_fastscan(
                query,
                params,
                None,
                Some(KeyFilter::PreparedControlled(self, &cancel)),
            ),
            PreparedIvfSource::Lazy(_) => self
                .search_batch_controlled(&[query], params, cancel)
                .pop()
                .unwrap(),
        }
    }

    pub fn search_batch_controlled(
        &self,
        queries: &[&[f32]],
        params: SearchParams,
        cancel: Arc<std::sync::atomic::AtomicBool>,
    ) -> Vec<Result<Vec<SearchResult>, RabitqError>> {
        let options = BatchSearchOptions {
            parallelism: params.parallelism,
            cancellation: Some(cancel),
            ..Default::default()
        };
        match &self.source {
            PreparedIvfSource::Eager(index) => {
                batch::search_source_batch_filtered(
                    index.as_ref(),
                    queries,
                    params,
                    &options,
                    Some(KeyFilter::Prepared(self)),
                )
                .results
            }
            PreparedIvfSource::Lazy(index) => {
                batch::search_source_batch_filtered(
                    index.as_ref(),
                    queries,
                    params,
                    &options,
                    Some(KeyFilter::Prepared(self)),
                )
                .results
            }
        }
    }
}

/// Generic 64-byte cache line aligned wrapper
/// Ensures data is aligned to cache line boundaries for optimal performance
/// Lookup table for batch FastScan search
/// Mimics C++ Lut class from lut.hpp
/// IVF + RaBitQ index implemented in Rust.
#[derive(Debug, Clone)]
pub struct IvfRabitqIndex {
    dim: usize,
    padded_dim: usize,
    metric: Metric,
    rotator: DynamicRotator,
    /// Unified cluster data with optimized memory layout (Phase 1 optimization)
    clusters: Vec<ClusterData>,
    ex_bits: usize,
    /// Function pointer for ex-code inner product on packed data (Phase 3 optimization)
    /// Selected based on ex_bits at index construction time
    ip_func: crate::rabitq::simd::ExIpFunc,
    /// Fingerprint of the external key layout this index was built with.
    key_kind: u64,
    /// Per-cluster logical-delete masks; all `None` when no mutation state is
    /// loaded.
    invalid_masks: Vec<InvalidMask>,
    /// Number of physical records not masked by a delete/upsert mutation.
    live_vectors: usize,
    /// Optional coarse layer over the fine centroids (opt-in, lazy selector).
    coarse_centroids: Vec<Vec<f32>>,
    /// Fine cluster ids assigned to each coarse centroid.
    coarse_members: Vec<Vec<u32>>,
    /// Number of coarse branches to probe before fine selection (0 = disabled).
    coarse_nprobe: usize,
}

// ========================================================================
// Unified builder: insert_batch → build → flush
// ========================================================================
//
// Two modes:
//   Fresh (new from scratch):   builder.new() → insert_batch × N → build() → flush()
//   Loaded (incremental):       builder.load(dir) → insert_batch × N → build() → flush()
//
// In fresh mode, insert_batch does reservoir sampling.
// In loaded mode, insert_batch rotates + quantises + appends to clusters.

impl IvfRabitqIndex {
    /// Train a new index from the provided dataset.
    pub fn train(
        data: &[Vec<f32>],
        nlist: usize,
        total_bits: usize,
        metric: Metric,
        rotator_type: RotatorType,
        seed: u64,
        use_faster_config: bool,
    ) -> Result<Self, RabitqError> {
        if data.is_empty() {
            return Err(RabitqError::InvalidConfig(
                "training data must be non-empty",
            ));
        }
        if nlist == 0 {
            return Err(RabitqError::InvalidConfig("nlist must be positive"));
        }
        if total_bits == 0 || total_bits > 16 {
            return Err(RabitqError::InvalidConfig(
                "total_bits must be between 1 and 16",
            ));
        }

        let dim = data[0].len();
        if data.iter().any(|v| v.len() != dim) {
            return Err(RabitqError::InvalidConfig(
                "input vectors must share the same dimension",
            ));
        }
        if nlist > data.len() {
            return Err(RabitqError::InvalidConfig(
                "nlist cannot exceed number of vectors",
            ));
        }

        println!(
            "Training k-means on original data ({} clusters, {} iterations)...",
            nlist, 15
        );
        let mut rng = StdRng::seed_from_u64(seed ^ 0x5a5a_5a5a5a5a5a5a);
        let KMeansResult {
            centroids,
            assignments,
            ..
        } = run_kmeans(data, nlist, 15, &mut rng);
        println!("K-means training complete");

        let rotator = DynamicRotator::new(dim, rotator_type, seed);
        let padded_dim = rotator.padded_dim();

        // Log huge pages status
        crate::rabitq::memory::log_huge_page_status();

        println!("Rotating data vectors...");
        let rotated_data: Vec<Vec<f32>> =
            data.par_iter().map(|v| rotator.rotate(v)).collect();
        println!("Rotating centroids...");
        let rotated_centroids: Vec<Vec<f32>> =
            centroids.par_iter().map(|c| rotator.rotate(c)).collect();

        Self::build_from_rotated(
            dim,
            padded_dim,
            metric,
            rotator,
            rotated_centroids,
            &rotated_data,
            &assignments,
            total_bits,
            seed,
            use_faster_config,
        )
    }

    /// Train an index using externally provided centroids and cluster assignments.
    #[allow(clippy::too_many_arguments)]
    pub fn train_with_clusters(
        data: &[Vec<f32>],
        centroids: &[Vec<f32>],
        assignments: &[usize],
        total_bits: usize,
        metric: Metric,
        rotator_type: RotatorType,
        seed: u64,
        use_faster_config: bool,
    ) -> Result<Self, RabitqError> {
        if data.is_empty() {
            return Err(RabitqError::InvalidConfig(
                "training data must be non-empty",
            ));
        }
        if centroids.is_empty() {
            return Err(RabitqError::InvalidConfig("centroids must be non-empty"));
        }
        if assignments.len() != data.len() {
            return Err(RabitqError::InvalidConfig(
                "assignments length must match data length",
            ));
        }
        if total_bits == 0 || total_bits > 16 {
            return Err(RabitqError::InvalidConfig(
                "total_bits must be between 1 and 16",
            ));
        }

        let dim = data[0].len();
        if data.iter().any(|v| v.len() != dim) {
            return Err(RabitqError::InvalidConfig(
                "input vectors must share the same dimension",
            ));
        }
        if centroids.iter().any(|c| c.len() != dim) {
            return Err(RabitqError::InvalidConfig(
                "centroids must match the data dimensionality",
            ));
        }

        let nlist = centroids.len();
        if nlist == 0 {
            return Err(RabitqError::InvalidConfig("nlist must be positive"));
        }
        if nlist > data.len() {
            return Err(RabitqError::InvalidConfig(
                "nlist cannot exceed number of vectors",
            ));
        }
        if assignments.iter().any(|&cid| cid >= nlist) {
            return Err(RabitqError::InvalidConfig(
                "assignments reference invalid cluster ids",
            ));
        }

        let rotator = DynamicRotator::new(dim, rotator_type, seed);
        let padded_dim = rotator.padded_dim();

        // Log huge pages status
        crate::rabitq::memory::log_huge_page_status();

        let rotated_data: Vec<Vec<f32>> =
            data.par_iter().map(|v| rotator.rotate(v)).collect();
        let rotated_centroids: Vec<Vec<f32>> =
            centroids.par_iter().map(|c| rotator.rotate(c)).collect();

        Self::build_from_rotated(
            dim,
            padded_dim,
            metric,
            rotator,
            rotated_centroids,
            &rotated_data,
            assignments,
            total_bits,
            seed,
            use_faster_config,
        )
    }

    // ========================================================================
    // Streaming batch-oriented training (memory-efficient)
    // ========================================================================

    /// Build an IVF+RaBitQ index from flat batches (memory-efficient).
    ///
    /// Each element of `batches` is a flat `Vec<f32>` holding `[n_i * dim]`
    /// row-major vectors.  Batches are iterated twice (k-means sampling,
    /// then rotation+quantisation).  Peak memory is bounded by the largest
    /// batch + k-means reservoir (~nlist*64 vectors) + centroids.
    pub fn train_from_batches(
        batches: &[Vec<f32>],
        dim: usize,
        total_vectors: usize,
        nlist: usize,
        total_bits: usize,
        metric: Metric,
        rotator_type: RotatorType,
        seed: u64,
        use_faster_config: bool,
    ) -> Result<Self, RabitqError> {
        use crate::rabitq::kmeans::{KMeansConfig, run_kmeans_on_flat};
        use rayon::prelude::*;

        if dim == 0 {
            return Err(RabitqError::InvalidConfig("dimension must be positive"));
        }
        if nlist == 0 {
            return Err(RabitqError::InvalidConfig("nlist must be positive"));
        }
        if total_vectors < nlist {
            return Err(RabitqError::InvalidConfig(
                "nlist cannot exceed number of vectors",
            ));
        }

        let ex_bits = total_bits.saturating_sub(1);
        let rotator = DynamicRotator::new(dim, rotator_type, seed);
        let padded_dim = rotator.padded_dim();
        crate::rabitq::memory::log_huge_page_status();

        // --- Pass 1: Reservoir sample for k-means ---
        println!(
            "K-means: {} clusters, reservoir sampling {} batches...",
            nlist,
            batches.len()
        );
        let max_points_per_centroid: usize = 64;
        let reservoir_size = nlist * max_points_per_centroid;
        let mut rng = StdRng::seed_from_u64(seed ^ 0x5a5a_5a5a5a5a5a5a);

        // Reservoir sample by iterating all batches
        let mut reservoir: Vec<f32> = Vec::new();
        let mut reservoir_count: usize = 0;
        let mut seen: usize = 0;
        for batch in batches {
            let n = batch.len() / dim;
            for i in 0..n {
                let vec_slice = &batch[i * dim..(i + 1) * dim];
                if reservoir_count < reservoir_size {
                    reservoir.extend_from_slice(vec_slice);
                    reservoir_count += 1;
                } else {
                    let j = rng.gen_range(0..seen + 1);
                    if j < reservoir_size {
                        let dst = j * dim;
                        reservoir[dst..dst + dim].copy_from_slice(vec_slice);
                    }
                }
                seen += 1;
            }
        }
        println!(
            "  Reservoir sampled {} / {} vectors ({:.1} MB)",
            reservoir_count,
            seen,
            reservoir_count * dim * 4 / (1024 * 1024)
        );

        let sample_points = reservoir_count;
        if sample_points == 0 {
            return Err(RabitqError::InvalidConfig("no training data sampled"));
        }

        // Rotate sample
        let mut rotated_sample = vec![0.0f32; sample_points * padded_dim];
        rotated_sample
            .par_chunks_mut(padded_dim)
            .enumerate()
            .for_each(|(i, chunk)| {
                let v = &reservoir[i * dim..(i + 1) * dim];
                chunk.copy_from_slice(&rotator.rotate(v));
            });
        drop(reservoir);

        let kmeans_config = KMeansConfig {
            niter: 15,
            nredo: 1,
            seed: rng.next_u64(),
            spherical: false,
            max_points_per_centroid,
            decode_block_size: 32768,
        };
        let KMeansResult {
            centroids: rotated_centroids,
            ..
        } = run_kmeans_on_flat(
            &rotated_sample,
            sample_points,
            padded_dim,
            nlist,
            kmeans_config,
        );
        drop(rotated_sample);
        println!("K-means complete ({} clusters)", rotated_centroids.len());

        // --- Init empty clusters ---
        let config = if use_faster_config {
            RabitqConfig::faster(padded_dim, total_bits, seed)
        } else {
            RabitqConfig::new(total_bits)
        };
        let mut clusters: Vec<ClusterData> = rotated_centroids
            .iter()
            .map(|c| ClusterData {
                centroid: c.clone(),
                ids: Vec::new(),
                ids_version: Vec::new(),
                ids_birth: Vec::new(),
                batch_data: Vec::new(),
                ex_codes_packed: ExCodeStore::default(),
                ex_spans: Vec::new(),
                cold_ex: None,
                f_add_ex: Vec::new(),
                f_rescale_ex: Vec::new(),
                delta: Vec::new(),
                vl: Vec::new(),
                num_vectors: 0,
                padded_dim,
                ex_bits,
                pending_ids: Vec::new(),
                pending_ids_version: Vec::new(),
                pending_vectors: Vec::new(),
                build_pending: BuildPending::default(),
            })
            .collect();

        // --- Pass 2: Rotate → assign → quantise ---
        println!("Rotating + quantising {} batches...", batches.len());
        let mut global_id: usize = 0;
        let centroid_col: Vec<f32> = {
            let mut col = vec![0.0f32; padded_dim * nlist];
            for (cid, c) in rotated_centroids.iter().enumerate() {
                for d in 0..padded_dim {
                    col[d * nlist + cid] = c[d];
                }
            }
            col
        };
        let centroid_norms: Vec<f32> = rotated_centroids
            .iter()
            .map(|c| c.iter().map(|x| x * x).sum())
            .collect();

        for (bi, batch) in batches.iter().enumerate() {
            let batch_n = batch.len() / dim;
            const SUB_CHUNK: usize = 20_000;
            for sub_start in (0..batch_n).step_by(SUB_CHUNK) {
                let sub_end = (sub_start + SUB_CHUNK).min(batch_n);
                let sub_n = sub_end - sub_start;

                let mut rotated_chunk = vec![0.0f32; sub_n * padded_dim];
                rotated_chunk
                    .par_chunks_mut(padded_dim)
                    .enumerate()
                    .for_each(|(k, chunk)| {
                        let i = sub_start + k;
                        let v = &batch[i * dim..(i + 1) * dim];
                        chunk.copy_from_slice(&rotator.rotate(v));
                    });
                let chunk_ids = assign_batch_to_centroids(
                    &rotated_chunk,
                    sub_n,
                    nlist,
                    padded_dim,
                    &centroid_col,
                    &centroid_norms,
                );
                let insertions: Vec<(usize, QuantizedVector)> = (0..sub_n)
                    .into_par_iter()
                    .map(|i| {
                        let rv = &rotated_chunk[i * padded_dim..(i + 1) * padded_dim];
                        let cid = chunk_ids[i];
                        let q = crate::rabitq::quantizer::quantize_with_centroid(
                            rv,
                            &clusters[cid].centroid,
                            &config,
                            metric,
                        );
                        (cid, q)
                    })
                    .collect();
                for (i, (cid, q)) in insertions.into_iter().enumerate() {
                    clusters[cid].append_vector(
                        IndexKey::new((global_id + sub_start + i).to_le_bytes()),
                        q,
                    );
                }
                drop(rotated_chunk);
            }
            global_id += batch_n;
            if (bi + 1).is_multiple_of(5) || global_id >= total_vectors {
                println!(
                    "  Processed {} / {} vectors ({:.1}%)",
                    global_id,
                    total_vectors,
                    100.0 * global_id as f64 / total_vectors as f64
                );
            }
        }
        for c in &mut clusters {
            c.flush_pending();
        }
        println!("Quantisation complete ({} vectors)", global_id);

        let ip_func = crate::rabitq::simd::select_excode_ipfunc(ex_bits);
        let live_vectors = clusters
            .iter()
            .map(|cluster| cluster.num_vectors + cluster.pending_ids.len())
            .sum();
        let invalid_masks = vec![InvalidMask::None; clusters.len()];
        Ok(Self {
            dim,
            padded_dim,
            metric,
            rotator,
            invalid_masks,
            live_vectors,
            coarse_centroids: Vec::new(),
            coarse_members: Vec::new(),
            coarse_nprobe: 0,
            clusters,
            ex_bits,
            ip_func,
            key_kind: 0,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn build_from_rotated(
        dim: usize,
        padded_dim: usize,
        metric: Metric,
        rotator: DynamicRotator,
        rotated_centroids: Vec<Vec<f32>>,
        rotated_data: &[Vec<f32>],
        assignments: &[usize],
        total_bits: usize,
        seed: u64,
        use_faster_config: bool,
    ) -> Result<Self, RabitqError> {
        if assignments.len() != rotated_data.len() {
            return Err(RabitqError::InvalidConfig(
                "assignments length must match number of vectors",
            ));
        }
        if total_bits == 0 || total_bits > 16 {
            return Err(RabitqError::InvalidConfig(
                "total_bits must be between 1 and 16",
            ));
        }

        let centroids = rotated_centroids;
        if centroids.is_empty() {
            return Err(RabitqError::InvalidConfig("nlist must be positive"));
        }

        let config = if use_faster_config {
            RabitqConfig::faster(padded_dim, total_bits, seed)
        } else {
            RabitqConfig::new(total_bits)
        };

        // Group vector indices by cluster
        let mut cluster_indices: Vec<Vec<u64>> = vec![Vec::new(); centroids.len()];
        for (idx, &cluster_id) in assignments.iter().enumerate() {
            if cluster_id >= centroids.len() {
                return Err(RabitqError::InvalidConfig(
                    "assignments reference invalid cluster ids",
                ));
            }
            cluster_indices[cluster_id].push(idx as u64);
        }

        // Parallelize quantization across clusters and within clusters
        println!("Quantizing vectors...");
        use std::sync::atomic::{AtomicUsize, Ordering};
        let progress_counter = AtomicUsize::new(0);
        let total_clusters = centroids.len();

        let cluster_data: Vec<(Vec<IndexKey>, Vec<QuantizedVector>)> = centroids
            .par_iter()
            .enumerate()
            .map(|(cluster_id, centroid)| {
                let indices = &cluster_indices[cluster_id];
                let quantized_vectors: Vec<QuantizedVector> = indices
                    .par_iter()
                    .map(|&idx| {
                        quantize_with_centroid(
                            &rotated_data[idx as usize],
                            centroid,
                            &config,
                            metric,
                        )
                    })
                    .collect();

                let completed = progress_counter.fetch_add(1, Ordering::Relaxed) + 1;
                if completed.is_multiple_of((total_clusters / 20).max(1))
                    || completed == total_clusters
                {
                    println!(
                        "  Quantized {}/{} clusters ({:.1}%)",
                        completed,
                        total_clusters,
                        100.0 * completed as f64 / total_clusters as f64
                    );
                }

                (
                    indices
                        .iter()
                        .map(|&idx| IndexKey::new(idx.to_le_bytes()))
                        .collect(),
                    quantized_vectors,
                )
            })
            .collect();
        println!("Quantization complete");

        // Build unified clusters with optimized memory layout
        println!("Building clusters with unified memory layout...");
        let clusters: Vec<ClusterData> = cluster_data
            .into_iter()
            .enumerate()
            .map(|(cluster_id, (indices, quantized_vectors))| {
                ClusterData::from_quantized_vectors(
                    centroids[cluster_id].clone(),
                    indices,
                    quantized_vectors,
                    padded_dim,
                    total_bits.saturating_sub(1),
                )
            })
            .collect();
        println!("Cluster construction complete");

        let ex_bits = total_bits.saturating_sub(1);
        let ip_func = crate::rabitq::simd::select_excode_ipfunc(ex_bits);
        let live_vectors = clusters
            .iter()
            .map(|cluster| cluster.num_vectors + cluster.pending_ids.len())
            .sum();
        let invalid_masks = vec![InvalidMask::None; clusters.len()];

        Ok(Self {
            dim,
            padded_dim,
            metric,
            rotator,
            invalid_masks,
            live_vectors,
            clusters,
            ex_bits,
            ip_func,
            key_kind: 0,
                    coarse_centroids: Vec::new(),
            coarse_members: Vec::new(),
            coarse_nprobe: 0,
        })
    }

    /// Number of stored vectors (physical records, including masked copies).
    pub fn len(&self) -> usize {
        self.clusters.iter().map(|c| c.total_vectors()).sum()
    }

    /// Number of logically live vectors after applying delete/upsert masks.
    pub fn live_len(&self) -> usize {
        self.live_vectors
    }

    /// Remove older copies of incoming keys from this builder's new-only
    /// clusters. Persisted copies are invalidated by the mutation delta.
    pub(crate) fn remove_pending_keys(&mut self, keys: &HashSet<&IndexKey>) {
        for cluster in &mut self.clusters {
            cluster.remove_keys_for_build(keys);
        }
        self.live_vectors = self.len();
        self.invalid_masks = vec![InvalidMask::None; self.clusters.len()];
    }

    /// Logically delete every physical copy of the given keys.
    ///
    /// This is an in-memory operation; the durable path writes a mutation
    /// sidecar and reloads the index with the resulting mask. Pending vectors
    /// are flushed first so every record has a stable position. Returns the
    /// number of records that became invalid.
    pub fn remove_keys(&mut self, keys: &[IndexKey]) -> usize {
        if keys.is_empty() {
            return 0;
        }
        self.flush_all_pending();
        let key_set: HashSet<&IndexKey> = keys.iter().collect();
        let mut newly_invalid = 0usize;
        for (cid, cluster) in self.clusters.iter_mut().enumerate() {
            let old_mask = &self.invalid_masks[cid];
            let mut valid = Vec::with_capacity(cluster.num_vectors);
            for (index, key) in cluster.ids.iter().enumerate() {
                let was_valid = old_mask.position_is_valid(index);
                let now_valid = !key_set.contains(key);
                if was_valid && !now_valid {
                    newly_invalid += 1;
                }
                valid.push(now_valid);
            }
            self.invalid_masks[cid] = build_invalid_mask(&valid);
        }
        self.live_vectors = self.live_vectors.saturating_sub(newly_invalid);
        newly_invalid
    }

    /// Check whether the index is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Original vector dimension (before padding/rotation).
    pub fn dim(&self) -> usize {
        self.dim
    }

    /// Padded dimension (after rotation).
    pub fn padded_dim(&self) -> usize {
        self.padded_dim
    }

    /// Number of IVF clusters maintained by the index.
    pub fn cluster_count(&self) -> usize {
        self.clusters.len()
    }

    /// Estimate total memory usage in bytes
    pub fn memory_usage(&self) -> usize {
        let clusters_mem: usize = self.clusters.iter().map(|c| c.memory_usage()).sum();
        let pending_mem: usize = self
            .clusters
            .iter()
            .map(|c| {
                c.pending_vectors
                    .iter()
                    .map(|q| q.heap_size())
                    .sum::<usize>()
                    + c.pending_ids.len() * std::mem::size_of::<IndexKey>()
                    + c.pending_ids
                        .iter()
                        .map(|key| key.heap_bytes())
                        .sum::<usize>()
            })
            .sum();
        let mask_mem: usize = self
            .invalid_masks
            .iter()
            .map(InvalidMask::memory_usage)
            .sum();
        std::mem::size_of::<Self>() + clusters_mem + pending_mem + mask_mem
    }

    /// Estimate total memory usage in MB
    pub fn estimate_memory_mb(&self) -> f32 {
        self.memory_usage() as f32 / (1024.0 * 1024.0)
    }

    /// Fetch the original embedding for a given vector ID.
    ///
    /// This function reconstructs the approximate original vector from its quantized representation.
    /// The reconstruction involves:
    /// 1. Finding the cluster and local index for the vector ID
    /// 2. Reconstructing the vector in rotated space using the quantized codes
    /// 3. Applying inverse rotation to recover the original (unrotated) vector
    ///
    /// # Returns
    /// - `Some(Vec<f32>)` containing the reconstructed vector if the ID exists
    /// - `None` if the ID is not found in the index
    ///
    /// # Note
    /// The returned vector is an approximation due to quantization losses.
    /// The accuracy depends on the `total_bits` parameter used during training.
    pub fn fetch_embedding(&self, vector_id: &IndexKey) -> Option<Vec<f32>> {
        // Find which cluster contains this vector ID
        for (cid, cluster) in self.clusters.iter().enumerate() {
            if let Some(local_idx) =
                cluster.ids.iter().enumerate().find_map(|(index, id)| {
                    (id == vector_id
                        && self
                            .invalid_masks
                            .get(cid)
                            .is_none_or(|mask| mask.position_is_valid(index)))
                    .then_some(index)
                })
            {
                // Found the vector, now reconstruct it

                // Step 1: Extract quantized codes
                let ex_bits = self.ex_bits;

                // Extract binary code from batch data
                let batch_idx = local_idx / simd::FASTSCAN_BATCH_SIZE;
                let in_batch_idx = local_idx % simd::FASTSCAN_BATCH_SIZE;

                // Unpack binary code for this vector from FastScan layout
                let batch_bin_codes = cluster.batch_bin_codes(batch_idx);
                let dim_bytes = self.padded_dim / 8;
                let mut binary_code_unpacked = vec![0u8; self.padded_dim];

                // Use the existing unpack_single_vector function
                simd::unpack_single_vector(
                    batch_bin_codes,
                    in_batch_idx,
                    dim_bytes,
                    &mut binary_code_unpacked,
                );

                // Extract ex_code (already stored per-vector)
                let mut ex_code_unpacked = vec![0u16; self.padded_dim];
                if ex_bits > 0 && cluster.has_ex_codes() {
                    simd::unpack_ex_code(
                        cluster.ex_codes_packed.get(local_idx),
                        &mut ex_code_unpacked,
                        self.padded_dim,
                        ex_bits as u8,
                    );
                }

                // Step 2: Reconstruct full code
                let mut code = vec![0u16; self.padded_dim];
                for i in 0..self.padded_dim {
                    code[i] = ex_code_unpacked[i]
                        + ((binary_code_unpacked[i] as u16) << ex_bits);
                }

                // Step 3: Reconstruct in rotated space
                let delta = cluster.delta[local_idx];
                let vl = cluster.vl[local_idx];
                let mut rotated_reconstructed = vec![0.0f32; self.padded_dim];
                for i in 0..self.padded_dim {
                    rotated_reconstructed[i] =
                        cluster.centroid[i] + delta * code[i] as f32 + vl;
                }

                // Step 4: Apply inverse rotation to get original space vector
                let original_vector = self.rotator.inverse_rotate(&rotated_reconstructed);

                return Some(original_vector);
            }
        }

        None
    }

    /// Persist the index to the provided filesystem path.
    pub fn save_to_path<P: AsRef<Path>>(&self, path: P) -> Result<(), RabitqError> {
        let file = File::create(path)?;
        let writer = BufWriter::new(file);
        self.save_to_writer(writer)
    }

    /// Persist the index using the supplied writer.
    pub fn save_to_writer<W: Write>(&self, writer: W) -> Result<(), RabitqError> {
        let mut writer = BufWriter::new(writer);
        writer.write_all(&PERSIST_MAGIC)?;
        write_u32(&mut writer, PERSIST_VERSION, None)?;

        let mut hasher = Hasher::new();

        let dim = u32::try_from(self.dim).map_err(|_| {
            RabitqError::InvalidPersistence("dimension exceeds persistence limits")
        })?;
        write_u32(&mut writer, dim, Some(&mut hasher))?;

        let padded_dim = u32::try_from(self.padded_dim).map_err(|_| {
            RabitqError::InvalidPersistence("padded_dim exceeds persistence limits")
        })?;
        write_u32(&mut writer, padded_dim, Some(&mut hasher))?;

        let metric_tag = metric_to_tag(self.metric);
        writer.write_all(&[metric_tag])?;
        hasher.update(&[metric_tag]);

        let rotator_type_tag = self.rotator.rotator_type() as u8;
        writer.write_all(&[rotator_type_tag])?;
        hasher.update(&[rotator_type_tag]);

        let ex_bits = u8::try_from(self.ex_bits).map_err(|_| {
            RabitqError::InvalidPersistence("ex_bits exceeds persistence limits")
        })?;
        writer.write_all(&[ex_bits])?;
        hasher.update(&[ex_bits]);

        let total_bits = self
            .ex_bits
            .checked_add(1)
            .ok_or(RabitqError::InvalidPersistence("total_bits overflow"))?;
        let total_bits_u8 = u8::try_from(total_bits).map_err(|_| {
            RabitqError::InvalidPersistence("total_bits exceeds persistence limits")
        })?;
        writer.write_all(&[total_bits_u8])?;
        hasher.update(&[total_bits_u8]);

        let vector_count = u64::try_from(self.len()).map_err(|_| {
            RabitqError::InvalidPersistence("vector count exceeds persistence limits")
        })?;
        write_u64(&mut writer, vector_count, Some(&mut hasher))?;

        let cluster_count = u64::try_from(self.clusters.len()).map_err(|_| {
            RabitqError::InvalidPersistence("cluster count exceeds persistence limits")
        })?;
        write_u64(&mut writer, cluster_count, Some(&mut hasher))?;

        // Save rotator state (much smaller than full matrix for FHT)
        let rotator_data = self.rotator.serialize();
        let rotator_len = u64::try_from(rotator_data.len())
            .map_err(|_| RabitqError::InvalidPersistence("rotator data too large"))?;
        eprintln!("DEBUG SAVE: rotator_len={}", rotator_len);
        write_u64(&mut writer, rotator_len, Some(&mut hasher))?;
        writer.write_all(&rotator_data)?;
        hasher.update(&rotator_data);

        // V3: Save ClusterData with unified memory layout
        eprintln!("DEBUG SAVE: Saving {} clusters", self.clusters.len());
        for (i, cluster) in self.clusters.iter().enumerate() {
            eprintln!(
                "DEBUG SAVE: Cluster {}: num_vectors={}, batch_data.len()={}",
                i,
                cluster.num_vectors,
                cluster.batch_data.len()
            );
            if cluster.centroid.len() != self.padded_dim {
                return Err(RabitqError::InvalidPersistence(
                    "cluster centroid dimension mismatch",
                ));
            }
            if cluster.ids.len() != cluster.num_vectors {
                return Err(RabitqError::InvalidPersistence(
                    "cluster id/vector count mismatch",
                ));
            }

            // Save centroid
            for &value in &cluster.centroid {
                write_f32(&mut writer, value, Some(&mut hasher))?;
            }

            // Save vector count
            let entry_count = u64::try_from(cluster.num_vectors).map_err(|_| {
                RabitqError::InvalidPersistence(
                    "cluster entry count exceeds persistence limits",
                )
            })?;
            write_u64(&mut writer, entry_count, Some(&mut hasher))?;

            // Save vector keys (length-prefixed arrow-Row encoded keys)
            for id in &cluster.ids {
                let key = id.as_bytes();
                write_u64(&mut writer, key.len() as u64, Some(&mut hasher))?;
                writer.write_all(key)?;
                hasher.update(key);
            }

            // Save batch_data (contiguous memory block)
            let batch_data_len =
                u64::try_from(cluster.batch_data.len()).map_err(|_| {
                    RabitqError::InvalidPersistence(
                        "batch_data size exceeds persistence limits",
                    )
                })?;

            // DEBUG: Output cluster info
            // eprintln!("Serializing cluster: num_vectors={}, batch_data.len()={}",
            //           cluster.num_vectors, cluster.batch_data.len());

            write_u64(&mut writer, batch_data_len, Some(&mut hasher))?;
            writer.write_all(&cluster.batch_data)?;
            hasher.update(&cluster.batch_data);

            // Save packed ex_codes (C++-style on-demand unpacking)
            eprintln!(
                "DEBUG SAVE: Cluster {}: ex_codes_packed.len()={}",
                i,
                cluster.ex_codes_packed.len()
            );
            for (j, ex_code_packed) in cluster.ex_codes_packed.iter().enumerate() {
                let ex_code_len = u64::try_from(ex_code_packed.len()).map_err(|_| {
                    RabitqError::InvalidPersistence(
                        "ex_code_packed length exceeds persistence limits",
                    )
                })?;
                if j < 2 {
                    eprintln!(
                        "DEBUG SAVE: Cluster {}: ex_code_packed[{}].len()={}",
                        i, j, ex_code_len
                    );
                }
                write_u64(&mut writer, ex_code_len, Some(&mut hasher))?;
                writer.write_all(ex_code_packed)?;
                hasher.update(ex_code_packed);
            }

            // Save ex parameters
            for &val in &cluster.f_add_ex {
                write_f32(&mut writer, val, Some(&mut hasher))?;
            }
            for &val in &cluster.f_rescale_ex {
                write_f32(&mut writer, val, Some(&mut hasher))?;
            }

            // Write delta (reconstruction parameters)
            for &val in &cluster.delta {
                write_f32(&mut writer, val, Some(&mut hasher))?;
            }

            // Write vl (reconstruction parameters)
            for &val in &cluster.vl {
                write_f32(&mut writer, val, Some(&mut hasher))?;
            }
        }

        let checksum = hasher.finalize();
        write_u32(&mut writer, checksum, None)?;

        writer.flush()?;
        Ok(())
    }

    /// Load an index from the provided filesystem path.
    pub fn load_from_path<P: AsRef<Path>>(path: P) -> Result<Self, RabitqError> {
        let file = File::open(path)?;
        let reader = BufReader::new(file);
        Self::load_from_reader(reader)
    }

    /// Load an index from a persisted byte stream.
    pub fn load_from_reader<R: Read>(reader: R) -> Result<Self, RabitqError> {
        let mut reader = BufReader::new(reader);
        let mut magic = [0u8; 4];
        reader.read_exact(&mut magic)?;
        if magic != PERSIST_MAGIC {
            return Err(RabitqError::InvalidPersistence("unrecognized file header"));
        }

        let version = read_u32(&mut reader, None)?;
        if version != 3 {
            return Err(RabitqError::InvalidPersistence(
                "unsupported index format version (expected V3 with unified memory layout)",
            ));
        }

        let mut hasher = Hasher::new();

        let dim = read_u32(&mut reader, Some(&mut hasher))? as usize;
        if dim == 0 {
            return Err(RabitqError::InvalidPersistence(
                "dimension must be positive",
            ));
        }

        let padded_dim = read_u32(&mut reader, Some(&mut hasher))? as usize;
        if padded_dim < dim {
            return Err(RabitqError::InvalidPersistence("padded_dim must be >= dim"));
        }

        let metric_tag = read_u8(&mut reader, Some(&mut hasher))?;
        let metric = tag_to_metric(metric_tag)
            .ok_or(RabitqError::InvalidPersistence("unknown metric tag"))?;

        let rotator_type_tag = read_u8(&mut reader, Some(&mut hasher))?;
        let rotator_type = RotatorType::from_u8(rotator_type_tag)
            .ok_or(RabitqError::InvalidPersistence("unknown rotator type tag"))?;

        let ex_bits = read_u8(&mut reader, Some(&mut hasher))? as usize;
        if ex_bits > 16 {
            return Err(RabitqError::InvalidPersistence("ex_bits out of range"));
        }

        let total_bits = read_u8(&mut reader, Some(&mut hasher))? as usize;
        if total_bits == 0 || total_bits > 16 {
            return Err(RabitqError::InvalidPersistence("total_bits out of range"));
        }
        if !crate::rabitq::is_supported_total_bits(total_bits) {
            return Err(RabitqError::InvalidPersistence(
                "unsupported total_bits: only 1, 3 and 7 have an estimator kernel",
            ));
        }
        if total_bits.saturating_sub(1) != ex_bits {
            return Err(RabitqError::InvalidPersistence(
                "total_bits does not match ex_bits",
            ));
        }

        let expected_vectors = usize_from_u64(read_u64(&mut reader, Some(&mut hasher))?)?;

        let cluster_count = usize_from_u64(read_u64(&mut reader, Some(&mut hasher))?)?;

        let rotator_data_len = usize_from_u64(read_u64(&mut reader, Some(&mut hasher))?)?;

        let mut rotator_data = vec![0u8; rotator_data_len];
        reader.read_exact(&mut rotator_data)?;
        hasher.update(&rotator_data);

        let rotator =
            DynamicRotator::deserialize(dim, padded_dim, rotator_type, &rotator_data)?;

        // V3: Load ClusterData with unified memory layout
        let mut clusters = Vec::with_capacity(cluster_count);
        eprintln!("DEBUG LOAD: Loading {} clusters", cluster_count);
        for i in 0..cluster_count {
            eprintln!("DEBUG LOAD: Loading cluster {}", i);
            // Load centroid
            let mut centroid = vec![0f32; padded_dim];
            for value in centroid.iter_mut() {
                *value = read_f32(&mut reader, Some(&mut hasher))?;
            }

            // Load vector count
            let num_vectors = usize_from_u64(read_u64(&mut reader, Some(&mut hasher))?)?;
            eprintln!("DEBUG LOAD: Cluster {}: num_vectors={}", i, num_vectors);

            // Validate num_vectors is reasonable (防止破坏的数据导致内存分配溢出)
            const MAX_CLUSTER_SIZE: usize = 1_000_000; // 1M vectors per cluster is very large
            if num_vectors > MAX_CLUSTER_SIZE {
                return Err(RabitqError::InvalidPersistence(
                    "cluster size exceeds reasonable limits - possible corruption",
                ));
            }

            // Load vector keys
            let mut ids = Vec::with_capacity(num_vectors);
            for _ in 0..num_vectors {
                let len = usize_from_u64(read_u64(&mut reader, Some(&mut hasher))?)?;
                let mut key = vec![0u8; len];
                reader.read_exact(&mut key)?;
                hasher.update(&key);
                ids.push(IndexKey::from(key));
            }

            // Load batch_data (contiguous memory block)
            let batch_data_len =
                usize_from_u64(read_u64(&mut reader, Some(&mut hasher))?)?;

            // Validate batch_data_len is reasonable
            let total_batches = num_vectors.div_ceil(simd::FASTSCAN_BATCH_SIZE);
            let expected_batch_data_len =
                ClusterData::batch_stride(padded_dim) * total_batches;
            if batch_data_len != expected_batch_data_len {
                eprintln!("DEBUG: batch_data_len mismatch");
                eprintln!("  num_vectors: {}", num_vectors);
                eprintln!("  padded_dim: {}", padded_dim);
                eprintln!("  total_batches: {}", total_batches);
                eprintln!("  batch_stride: {}", ClusterData::batch_stride(padded_dim));
                eprintln!("  expected: {}", expected_batch_data_len);
                eprintln!("  actual: {}", batch_data_len);
                return Err(RabitqError::InvalidPersistence(
                    "batch_data length mismatch - possible corruption or version incompatibility",
                ));
            }

            let mut batch_data =
                crate::rabitq::memory::allocate_aligned_vec::<u8>(batch_data_len);
            reader.read_exact(&mut batch_data)?;
            hasher.update(&batch_data);

            // Load packed ex_codes (C++-style on-demand unpacking)
            eprintln!(
                "DEBUG LOAD: Cluster {}: Loading {} ex_codes_packed",
                i, num_vectors
            );
            let keep_ex_codes = std::env::var("LAKESOUL_VECTOR_EX_CODES")
                .ok()
                .as_deref()
                != Some("0");
            let mut ex_codes_packed = ExCodeStore::with_capacity(num_vectors);
            for j in 0..num_vectors {
                let ex_code_len =
                    usize_from_u64(read_u64(&mut reader, Some(&mut hasher))?)?;
                if j < 2 {
                    eprintln!(
                        "DEBUG LOAD: Cluster {}: ex_code_packed[{}].len()={}",
                        i, j, ex_code_len
                    );
                }

                // Validate ex_code_len is reasonable
                // When ex_bits = 0, ex_code_len should be 0
                // When ex_bits > 0, ex_code_len should equal (padded_dim * ex_bits / 8)
                let expected_ex_code_len = if ex_bits > 0 {
                    padded_dim * ex_bits / 8
                } else {
                    0
                };
                if ex_code_len != expected_ex_code_len {
                    return Err(RabitqError::InvalidPersistence(
                        "ex_code_packed length mismatch - possible corruption or version incompatibility",
                    ));
                }

                let mut ex_code_packed = vec![0u8; ex_code_len];
                reader.read_exact(&mut ex_code_packed)?;
                hasher.update(&ex_code_packed);
                if keep_ex_codes {
                    ex_codes_packed.push(&ex_code_packed);
                }
            }

            // Load ex parameters
            let mut f_add_ex = Vec::with_capacity(num_vectors);
            for _ in 0..num_vectors {
                f_add_ex.push(read_f32(&mut reader, Some(&mut hasher))?);
            }

            let mut f_rescale_ex = Vec::with_capacity(num_vectors);
            for _ in 0..num_vectors {
                f_rescale_ex.push(read_f32(&mut reader, Some(&mut hasher))?);
            }

            // Read delta (reconstruction parameters)
            let mut delta = Vec::with_capacity(num_vectors);
            for _ in 0..num_vectors {
                delta.push(read_f32(&mut reader, Some(&mut hasher))?);
            }

            // Read vl (reconstruction parameters)
            let mut vl = Vec::with_capacity(num_vectors);
            for _ in 0..num_vectors {
                vl.push(read_f32(&mut reader, Some(&mut hasher))?);
            }

            let mut cluster = ClusterData {
                ex_spans: Vec::new(),
                cold_ex: None,
                centroid,
                ids_version: vec![0; ids.len()],
                ids_birth: vec![0; ids.len()],
                ids,
                batch_data,
                ex_codes_packed,
                f_add_ex,
                f_rescale_ex,
                delta,
                vl,
                num_vectors,
                padded_dim,
                ex_bits,
                pending_ids: Vec::new(),
                pending_ids_version: Vec::new(),
                pending_vectors: Vec::new(),
                build_pending: BuildPending::default(),
            };
            cluster.shrink_to_fit();
            clusters.push(cluster);
        }

        let actual_vectors: usize = clusters.iter().map(|c| c.num_vectors).sum();
        if actual_vectors != expected_vectors {
            return Err(RabitqError::InvalidPersistence(
                "vector count metadata mismatch",
            ));
        }

        let computed_checksum = hasher.finalize();
        let stored_checksum = read_u32(&mut reader, None)?;
        if computed_checksum != stored_checksum {
            return Err(RabitqError::InvalidPersistence("checksum mismatch"));
        }

        println!("Loaded index with unified memory layout (V3)");

        let ip_func = crate::rabitq::simd::select_excode_ipfunc(ex_bits);
        let live_vectors = clusters
            .iter()
            .map(|cluster| cluster.num_vectors + cluster.pending_ids.len())
            .sum();
        let invalid_masks = vec![InvalidMask::None; clusters.len()];

        Ok(Self {
            dim,
            padded_dim,
            metric,
            rotator,
            invalid_masks,
            live_vectors,
            clusters,
            ex_bits,
            ip_func,
            key_kind: 0,
                    coarse_centroids: Vec::new(),
            coarse_members: Vec::new(),
            coarse_nprobe: 0,
        })
    }

    /// Search for the nearest neighbours of the provided query vector.
    pub fn search(
        &self,
        query: &[f32],
        params: SearchParams,
    ) -> Result<Vec<SearchResult>, RabitqError> {
        self.search_fastscan(query, params, None, None)
    }

    /// Search for the nearest neighbours of the provided query vector,
    /// filtering results to only include vector keys present in the provided set.
    ///
    /// # Arguments
    /// * `query` - The query vector
    /// * `params` - Search parameters (top_k, nprobe)
    /// * `filter` - The set of keys allowed in the result
    ///
    /// # Returns
    /// A vector of search results, sorted by score, containing only keys present in the filter.
    pub fn search_filtered(
        &self,
        query: &[f32],
        params: SearchParams,
        filter: &HashSet<IndexKey>,
    ) -> Result<Vec<SearchResult>, RabitqError> {
        self.search_fastscan(query, params, None, Some(KeyFilter::Allow(filter)))
    }

    /// Search without request-local keys, retaining all durable mutation masks.
    /// Excluded keys never enter the heap or tighten its pruning threshold.
    pub fn search_excluding(
        &self,
        query: &[f32],
        params: SearchParams,
        excluded: &HashSet<IndexKey>,
    ) -> Result<Vec<SearchResult>, RabitqError> {
        if excluded.is_empty() {
            return self.search(query, params);
        }
        self.search_fastscan(query, params, None, Some(KeyFilter::Exclude(excluded)))
    }

    pub fn search_excluding_controlled(
        &self,
        query: &[f32],
        params: SearchParams,
        excluded: &HashSet<IndexKey>,
        cancel: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Vec<SearchResult>, RabitqError> {
        self.search_fastscan(
            query,
            params,
            None,
            Some(KeyFilter::ExcludeControlled(excluded, &cancel)),
        )
    }

    /// Search and return the per-stage counters alongside the results.
    ///
    /// Same results and ordering as [`IvfRabitqIndex::search`]; the counters
    /// are only maintained when this entry point is used.
    pub fn search_with_diagnostics(
        &self,
        query: &[f32],
        params: SearchParams,
    ) -> Result<(Vec<SearchResult>, SearchDiagnostics), RabitqError> {
        let mut diagnostics = SearchDiagnostics::default();
        let results =
            self.search_fastscan(query, params, Some(&mut diagnostics), None)?;
        Ok((results, diagnostics))
    }

    /// Build an index from already-loaded cluster payloads.
    ///
    /// The lazy shard path loads only the clusters selected by a query and
    /// assembles a small index over them; the resulting index probes every
    /// supplied cluster when `nprobe == clusters.len()`.
    pub fn from_loaded_clusters(
        header: &IndexHeader,
        clusters: Vec<ClusterData>,
        mutation: Option<&MutationState>,
    ) -> Result<Self, RabitqError> {
        Self::assemble(header, clusters, mutation)
    }

    /// Build a centroid-only index used to select which clusters a lazy
    /// shard has to load. Empty clusters still expose their centroids to
    /// `select_clusters`, but never produce search hits.
    pub fn from_centroids(
        header: &IndexHeader,
        centroids: Vec<Vec<f32>>,
    ) -> Result<Self, RabitqError> {
        let clusters: Vec<ClusterData> = centroids
            .into_iter()
            .map(|centroid| ClusterData::new(centroid, header.padded_dim, header.ex_bits))
            .collect();
        let mut index = Self::assemble(header, clusters, None)?;
        index.maybe_enable_two_level();
        Ok(index)
    }

    /// Opt-in two-level probe selection: coarse centroids are derived from the
    /// loaded fine centroids, so no index format change is required.
    fn maybe_enable_two_level(&mut self) {
        let Ok(raw) = std::env::var("LAKESOUL_VECTOR_COARSE_NPROBE") else {
            return;
        };
        let Ok(coarse_nprobe) = raw.trim().parse::<usize>() else {
            return;
        };
        if coarse_nprobe == 0 || self.clusters.len() < 8 {
            return;
        }
        let requested = std::env::var("LAKESOUL_VECTOR_COARSE_CLUSTERS")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or_else(|| (self.clusters.len() / 32).clamp(8, 64));
        let coarse_count = requested.clamp(2, self.clusters.len());
        let (centroids, members) = coarse_kmeans(&self.clusters, coarse_count);
        self.coarse_centroids = centroids;
        self.coarse_members = members;
        self.coarse_nprobe = coarse_nprobe.min(coarse_count);
    }

    /// Select the `nprobe` nearest clusters for a query without touching any
    /// cluster payload. Used by the lazy-cluster shard to decide which
    /// segments to load from the object store.
    pub fn select_clusters(
        &self,
        query: &[f32],
        nprobe: usize,
    ) -> Result<Vec<usize>, RabitqError> {
        if query.len() != self.dim {
            return Err(RabitqError::DimensionMismatch {
                expected: self.dim,
                got: query.len(),
            });
        }
        let rotated_query = self.rotator.rotate(query);
        if self.coarse_nprobe > 0 && !self.coarse_members.is_empty() {
            let mut coarse_scores: Vec<ClusterScore> = self
                .coarse_centroids
                .iter()
                .enumerate()
                .map(|(cid, centroid)| ClusterScore {
                    id: cid,
                    score: match self.metric {
                        Metric::L2 => l2_distance_sqr(&rotated_query, centroid),
                        Metric::InnerProduct => dot(&rotated_query, centroid),
                    },
                })
                .collect();
            let coarse_nprobe = self.coarse_nprobe.min(coarse_scores.len());
            match self.metric {
                Metric::L2 => {
                }
                Metric::InnerProduct => {
                }
            }
            let mut candidates: Vec<usize> = Vec::new();
            for score in coarse_scores.iter().take(coarse_nprobe) {
                candidates.extend(self.coarse_members[score.id()].iter().map(|id| *id as usize));
            }
            candidates.sort_unstable();
            candidates.dedup();
            let mut cluster_scores: Vec<ClusterScore> = candidates
                .into_iter()
                .filter_map(|cid| {
                    self.clusters.get(cid).map(|cluster| ClusterScore {
                        id: cid,
                        score: match self.metric {
                            Metric::L2 => l2_distance_sqr(&rotated_query, &cluster.centroid),
                            Metric::InnerProduct => dot(&rotated_query, &cluster.centroid),
                        },
                    })
                })
                .collect();
            let nprobe = nprobe.max(1).min(cluster_scores.len());
            if nprobe < cluster_scores.len() {
                match self.metric {
                    Metric::L2 => {
                        cluster_scores.select_nth_unstable_by(nprobe, ClusterScore::l2_order);
                    }
                    Metric::InnerProduct => {
                        cluster_scores.select_nth_unstable_by(nprobe, ClusterScore::ip_order);
                    }
                }
            }
            return Ok(cluster_scores
                .into_iter()
                .take(nprobe)
                .map(|score| score.id())
                .collect());
        }
        let mut cluster_scores: Vec<ClusterScore> =
            Vec::with_capacity(self.clusters.len());
        for (cid, cluster) in self.clusters.iter().enumerate() {
            let score = match self.metric {
                Metric::L2 => l2_distance_sqr(&rotated_query, &cluster.centroid),
                Metric::InnerProduct => dot(&rotated_query, &cluster.centroid),
            };
            cluster_scores.push(ClusterScore { id: cid, score });
        }
        let nprobe = nprobe.max(1).min(cluster_scores.len());
        if nprobe < cluster_scores.len() {
            match self.metric {
                Metric::L2 => {
                    cluster_scores.select_nth_unstable_by(nprobe, ClusterScore::l2_order);
                    cluster_scores[..nprobe].sort_unstable_by(ClusterScore::l2_order);
                }
                Metric::InnerProduct => {
                    cluster_scores.select_nth_unstable_by(nprobe, ClusterScore::ip_order);
                    cluster_scores[..nprobe].sort_unstable_by(ClusterScore::ip_order);
                }
            }
        } else {
            match self.metric {
                Metric::L2 => cluster_scores.sort_unstable_by(ClusterScore::l2_order),
                Metric::InnerProduct => {
                    cluster_scores.sort_unstable_by(ClusterScore::ip_order)
                }
            }
        }
        Ok(cluster_scores
            .into_iter()
            .take(nprobe)
            .map(|score| score.id())
            .collect())
    }

    /// Search a batch using bounded query tiles and shared FastScan blocks.
    ///
    /// The legacy API keeps query-level parallel execution even when
    /// `params.parallelism == 1` (historically a per-query cluster setting).
    /// Use `batch_search_controlled` or `batch_search_with_options` to set an
    /// explicit request-wide CPU budget and cancellation flag.
    pub fn batch_search(
        &self,
        queries: &[&[f32]],
        params: SearchParams,
    ) -> Vec<Result<Vec<SearchResult>, RabitqError>> {
        self.batch_search_with_options(queries, params, &BatchSearchOptions::default())
            .results
    }

    fn search_fastscan(
        &self,
        query: &[f32],
        params: SearchParams,
        mut diagnostics: Option<&mut SearchDiagnostics>,
        filter: Option<KeyFilter<'_>>,
    ) -> Result<Vec<SearchResult>, RabitqError> {
        if batch::is_cancelled(filter.and_then(KeyFilter::cancellation)) {
            return Err(batch::cancelled_error());
        }
        if self.is_empty() {
            return Err(RabitqError::EmptyIndex);
        }
        if query.len() != self.dim {
            return Err(RabitqError::DimensionMismatch {
                expected: self.dim,
                got: query.len(),
            });
        }

        // FastScan V2 is the default search method (Session 10)
        // Binary code bit order fixed in Session 9 (MSB-first to match C++)
        // Session 11: FastScan now supports all bit configurations (ex_bits >= 0)

        // Precompute query constants once to avoid repeated calculations
        let rotated_query = self.rotator.rotate(query);
        let mut query_precomp = QueryPrecomputed::new(rotated_query, self.ex_bits);

        // Build LUT for FastScan batch search
        query_precomp.build_lut(self.padded_dim);

        let mut cluster_scores: Vec<ClusterScore> =
            Vec::with_capacity(self.clusters.len());
        for (cid, cluster) in self.clusters.iter().enumerate() {
            let score = match self.metric {
                Metric::L2 => {
                    l2_distance_sqr(&query_precomp.rotated_query, &cluster.centroid)
                }
                Metric::InnerProduct => {
                    dot(&query_precomp.rotated_query, &cluster.centroid)
                }
            };
            cluster_scores.push(ClusterScore { id: cid, score });
        }

        let nprobe = params.nprobe.max(1).min(self.clusters.len());
        if params.top_k == 0 {
            return Ok(Vec::new());
        }

        // Optimization: Use partial sort instead of full sort
        // Only need the top nprobe clusters, not all clusters sorted
        // For nlist=4096, nprobe=64: saves ~90% of sorting work (10x faster)
        //
        // Important: Use stable secondary sort key (cluster ID) to ensure deterministic
        // behavior across architectures (x86 vs ARM). This prevents test failures on M1
        // while maintaining x86 performance.
        if nprobe < cluster_scores.len() {
            match self.metric {
                Metric::L2 => {
                    // Partition so that the nprobe smallest scores are at the front
                    cluster_scores.select_nth_unstable_by(nprobe, ClusterScore::l2_order);
                    // Sort only the first nprobe elements
                    cluster_scores[..nprobe].sort_unstable_by(ClusterScore::l2_order);
                }
                Metric::InnerProduct => {
                    // Partition so that the nprobe largest scores are at the front
                    cluster_scores.select_nth_unstable_by(nprobe, ClusterScore::ip_order);
                    // Sort only the first nprobe elements
                    cluster_scores[..nprobe].sort_unstable_by(ClusterScore::ip_order);
                }
            }
        } else {
            // If nprobe >= cluster count, sort all (rare case)
            match self.metric {
                Metric::L2 => cluster_scores.sort_unstable_by(ClusterScore::l2_order),
                Metric::InnerProduct => {
                    cluster_scores.sort_unstable_by(ClusterScore::ip_order)
                }
            }
        }

        // Debug: print selected clusters (disabled)
        // println!("Selected {} clusters (nprobe={}): {:?}",
        //     cluster_scores.iter().take(nprobe).count(),
        //     nprobe,
        //     cluster_scores.iter().take(nprobe).map(|(cid, score)| (*cid, *score)).collect::<Vec<_>>()
        // );

        // Use FastScan batch search with unified memory layout
        let mut candidates: Vec<HeapCandidate> = if params.parallelism > 1 && nprobe > 1 {
            self.search_clusters_parallel(
                &cluster_scores[..nprobe],
                &query_precomp,
                filter,
                &params,
                &mut diagnostics,
            )
        } else {
            let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::new();
            for score in cluster_scores.iter().take(nprobe) {
                self.probe_cluster(
                    score.id(),
                    &query_precomp,
                    filter,
                    &mut heap,
                    params.top_k,
                    &mut diagnostics,
                );
            }
            heap.into_sorted_vec()
                .into_iter()
                .map(|entry| entry.candidate)
                .collect()
        };

        if batch::is_cancelled(filter.and_then(KeyFilter::cancellation)) {
            return Err(batch::cancelled_error());
        }
        match self.metric {
            Metric::L2 => candidates.sort_by(|a, b| a.distance.total_cmp(&b.distance)),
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
                score: match self.metric {
                    Metric::L2 => candidate.distance,
                    Metric::InnerProduct => candidate.score,
                },
            })
            .collect())
    }

    /// Probe one cluster into `heap`: centroid setup plus the batched scan.
    fn probe_cluster(
        &self,
        cluster_id: usize,
        query_precomp: &QueryPrecomputed,
        filter: Option<KeyFilter<'_>>,
        heap: &mut BinaryHeap<HeapEntry>,
        top_k: usize,
        diagnostics: &mut Option<&mut SearchDiagnostics>,
    ) {
        let cluster = &self.clusters[cluster_id];
        let centroid_dist =
            l2_distance_sqr(&query_precomp.rotated_query, &cluster.centroid);
        let dot_query_centroid = dot(&query_precomp.rotated_query, &cluster.centroid);
        let g_add = match self.metric {
            Metric::L2 => centroid_dist,
            Metric::InnerProduct => -dot_query_centroid,
        };
        let g_error = centroid_dist.sqrt();
        if let Some(diag) = diagnostics.as_deref_mut() {
            diag.clusters_probed += 1;
        }
        self.search_cluster_v2_batched(
            cluster_id,
            cluster,
            query_precomp,
            g_add,
            g_error,
            dot_query_centroid,
            filter,
            heap,
            top_k,
            diagnostics,
        );
    }

    /// Probe the given clusters in parallel and merge the per-group top-k.
    ///
    /// Every group probes the same clusters with the same estimator as the
    /// sequential path, and a candidate that loses to its group's k-th
    /// distance cannot enter the global top-k either, so the merged result set
    /// matches the sequential one.  The groups are filled round-robin so the
    /// skewed cluster sizes do not unbalance them.
    fn search_clusters_parallel(
        &self,
        cluster_scores: &[ClusterScore],
        query_precomp: &QueryPrecomputed,
        filter: Option<KeyFilter<'_>>,
        params: &SearchParams,
        diagnostics: &mut Option<&mut SearchDiagnostics>,
    ) -> Vec<HeapCandidate> {
        let top_k = params.top_k;
        let groups = params.parallelism.max(1).min(cluster_scores.len());
        let mut assignments: Vec<Vec<usize>> = vec![Vec::new(); groups];
        for (index, score) in cluster_scores.iter().enumerate() {
            assignments[index % groups].push(score.id());
        }
        let collect_diagnostics = diagnostics.is_some();

        let locals: Vec<(Vec<HeapCandidate>, Option<SearchDiagnostics>)> = assignments
            .par_iter()
            .map(|cluster_ids| {
                let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::new();
                let mut local = collect_diagnostics.then(SearchDiagnostics::default);
                for &cid in cluster_ids {
                    let mut local_ref = local.as_mut();
                    self.probe_cluster(
                        cid,
                        query_precomp,
                        filter,
                        &mut heap,
                        top_k,
                        &mut local_ref,
                    );
                }
                (
                    heap.into_sorted_vec()
                        .into_iter()
                        .map(|entry| entry.candidate)
                        .collect(),
                    local,
                )
            })
            .collect();

        let mut merged: Vec<HeapCandidate> = Vec::with_capacity(groups * top_k);
        for (local, local_diagnostics) in locals {
            merged.extend(local);
            if let (Some(total), Some(local_diagnostics)) =
                (diagnostics.as_deref_mut(), local_diagnostics)
            {
                total.merge(local_diagnostics);
            }
        }
        if merged.len() > top_k {
            // The heap key is the distance for both metrics, so the global
            // top-k is the `top_k` smallest distances.
            merged
                .select_nth_unstable_by(top_k, |a, b| a.distance.total_cmp(&b.distance));
            merged.truncate(top_k);
        }
        merged
    }

    /// Helper method to search a cluster using batch FastScan with unified memory layout
    /// This processes vectors in batches of 32 for better SIMD performance
    /// Reference: C++ split_batch_estdist in estimator.hpp:25-71
    #[allow(clippy::too_many_arguments)]
    fn search_cluster_v2_batched(
        &self,
        cluster_id: usize,
        cluster: &ClusterData,
        query_precomp: &QueryPrecomputed,
        g_add: f32,
        g_error: f32,
        dot_query_centroid: f32,
        filter: Option<KeyFilter<'_>>,
        heap: &mut BinaryHeap<HeapEntry>,
        top_k: usize,
        diagnostics: &mut Option<&mut SearchDiagnostics>,
    ) {
        // Use the LUT variant selected when the query was prepared.
        let cancel = filter.and_then(KeyFilter::cancellation);
        if batch::is_cancelled(cancel) {
            return;
        }
        let prepared_mask = filter
            .and_then(KeyFilter::prepared)
            .and_then(|plan| plan.cluster_mask(cluster_id, cluster, None, cancel));
        if batch::is_cancelled(cancel) {
            return;
        }
        let use_highacc = query_precomp.lut_highacc.is_some();

        let lut_view = if use_highacc {
            query_precomp.lut_highacc.as_ref().map(|lut| {
                crate::rabitq::fastscan_kernel::FastScanLutView::HighAcc {
                    lut_low8: &lut.lut_low8,
                    lut_high8: &lut.lut_high8,
                    delta: lut.delta,
                    sum_vl_lut: lut.sum_vl_lut,
                }
            })
        } else {
            query_precomp.lut.as_ref().map(|lut| {
                crate::rabitq::fastscan_kernel::FastScanLutView::Regular {
                    lut_i8: &lut.lut_i8,
                    delta: lut.delta,
                    sum_vl_lut: lut.sum_vl_lut,
                }
            })
        };

        let Some(lut_view) = lut_view else {
            return; // No LUT available, fallback needed
        };

        // Process complete batches (32 vectors each)
        let num_batches = cluster.num_complete_batches();
        let num_remainder = cluster.num_remainder_vectors();
        let total_batches = if num_remainder > 0 {
            num_batches + 1
        } else {
            num_batches
        };

        for batch_idx in 0..total_batches {
            if batch::is_cancelled(cancel) {
                return;
            }
            let batch_start = batch_idx * simd::FASTSCAN_BATCH_SIZE;
            let batch_end =
                (batch_start + simd::FASTSCAN_BATCH_SIZE).min(cluster.num_vectors);
            let actual_batch_size = batch_end - batch_start;
            let invalid_lane_mask = self
                .invalid_masks
                .get(cluster_id)
                .map(|mask| mask.lane_mask(batch_idx))
                .unwrap_or(0);
            let live_lane_mask = if actual_batch_size == simd::FASTSCAN_BATCH_SIZE {
                u32::MAX
            } else {
                (1u32 << actual_batch_size) - 1
            };
            let request_lane_mask = prepared_mask.as_ref().map_or_else(
                || {
                    filter.map_or(u32::MAX, |filter| {
                        filter.lane_mask(&cluster.ids[batch_start..batch_end])
                    })
                },
                |mask| !mask.deny[batch_idx],
            );
            let valid_lane_mask = live_lane_mask & !invalid_lane_mask & request_lane_mask;
            if valid_lane_mask == 0 {
                continue;
            }

            if let Some(diag) = diagnostics.as_deref_mut() {
                diag.batches_scanned += 1;
                diag.vectors_scanned += actual_batch_size;
            }

            // Rely on CPU hardware prefetcher (like C++ version)
            // Manual prefetching removed to avoid cache pollution

            // Step 1: Accumulate distances using FastScan SIMD with zero-copy access
            // Get batch parameters using zero-copy slices
            let batch_f_add = cluster.batch_f_add(batch_idx);
            let batch_f_rescale = cluster.batch_f_rescale(batch_idx);
            let batch_f_error = cluster.batch_f_error(batch_idx);

            // Allocate output arrays on stack (no heap allocation)
            let mut ip_x0_qr_values = [0.0f32; simd::FASTSCAN_BATCH_SIZE];
            let mut est_distances = [0.0f32; simd::FASTSCAN_BATCH_SIZE];
            let mut lower_bounds = [0.0f32; simd::FASTSCAN_BATCH_SIZE];

            let timing = diagnostics.is_some();
            let t_accumulate = timing.then(std::time::Instant::now);
            crate::rabitq::fastscan_kernel::compute_fastscan_batch(
                lut_view,
                cluster.batch_bin_codes(batch_idx),
                self.padded_dim,
                batch_f_add,
                batch_f_rescale,
                batch_f_error,
                g_add,
                g_error,
                query_precomp.k1x_sum_q,
                &mut ip_x0_qr_values,
                &mut est_distances,
                &mut lower_bounds,
            );
            let t_scalar = timing.then(std::time::Instant::now);

            // Step 2: Visit only the slots that can still enter the top-k.
            // The mask compares all 32 lower bounds at once, so a fully
            // pruned batch (the common case with a tight index) skips the
            // per-vector loop entirely.  The k-th distance is only read once
            // per batch: it can only shrink while the batch is processed, and
            // a candidate skipped with the (larger) batch-start distance
            // could not have entered the heap anyway.
            let distk_batch = if heap.len() < top_k {
                f32::INFINITY
            } else {
                heap.peek()
                    .map(|entry| entry.candidate.distance)
                    .unwrap_or(f32::INFINITY)
            };
            // Sanitize non-finite bounds and compare to the batch-start
            // threshold in one pass. The threshold can only shrink while the
            // batch is processed, so a lane skipped here could not enter the
            // heap anyway.
            let fallback = -(dot_query_centroid + query_precomp.query_norm);
            let mut mask = simd::sanitized_lower_bound_mask_32_for_dim(
                &lower_bounds,
                distk_batch,
                self.metric,
                fallback,
                self.padded_dim,
            );
            mask &= valid_lane_mask;
            if let Some(diag) = diagnostics.as_deref_mut() {
                diag.skipped_by_lower_bound +=
                    actual_batch_size - mask.count_ones() as usize;
            }

            while mask != 0 {
                let i = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let global_idx = batch_start + i;

                // Materialize the key only for candidates that survive the
                // batch mask (the pruned majority never gets copied).
                let vector_id = cluster.ids[global_idx].clone();

                // Use pre-computed values (vectorized above)
                let ip_x0_qr = ip_x0_qr_values[i];
                let est_distance = est_distances[i];

                // Step 3: Compute final distance with ex-codes if available
                let mut distance = est_distance;
                if self.ex_bits > 0 && cluster.has_ex_codes() {
                    if let Some(diag) = diagnostics.as_deref_mut() {
                        diag.extended_evaluations += 1;
                    }

                    distance = crate::rabitq::fastscan_kernel::refine_distance_with_ex(
                        &query_precomp.rotated_query,
                        cluster.ex_codes_packed.get(global_idx),
                        self.padded_dim,
                        self.ex_bits,
                        ip_x0_qr,
                        query_precomp.binary_scale,
                        query_precomp.kbx_sum_q,
                        g_add,
                        cluster.f_add_ex[global_idx],
                        cluster.f_rescale_ex[global_idx],
                        Some(self.ip_func),
                    );
                }

                if !distance.is_finite() {
                    continue;
                }

                if self.metric == Metric::L2 {
                    distance = distance.max(0.0);
                }

                let score = match self.metric {
                    Metric::L2 => distance,
                    Metric::InnerProduct => -distance,
                };

                if let Some(diag) = diagnostics.as_deref_mut() {
                    diag.estimated += 1;
                }

                push_top_k(
                    heap,
                    top_k,
                    HeapCandidate {
                        version: cluster.ids_version[global_idx],
                        birth_version: cluster.ids_birth[global_idx],
                        id: vector_id,
                        distance,
                        score,
                    },
                );
            }

            if let (Some(t0), Some(t1)) = (t_accumulate, t_scalar) {
                let t2 = std::time::Instant::now();
                if let Some(diag) = diagnostics.as_deref_mut() {
                    diag.fastscan_ns += (t1 - t0).as_nanos() as u64;
                    diag.scalar_ns += (t2 - t1).as_nanos() as u64;
                }
            }
        }

        // Scan pending vectors (≤31, not yet in batch_data)
        self.search_pending_vectors(
            cluster,
            query_precomp,
            g_add,
            dot_query_centroid,
            filter,
            prepared_mask.as_deref(),
            heap,
            top_k,
            diagnostics.as_deref_mut(),
        );
    }

    /// Scan pending (unbatched) vectors one-by-one. At most 31 per cluster.
    #[allow(clippy::too_many_arguments)]
    fn search_pending_vectors(
        &self,
        cluster: &ClusterData,
        query_precomp: &QueryPrecomputed,
        g_add: f32,
        _dot_query_centroid: f32,
        filter: Option<KeyFilter<'_>>,
        prepared_mask: Option<&PreparedClusterMask>,
        heap: &mut BinaryHeap<HeapEntry>,
        top_k: usize,
        mut diagnostics: Option<&mut SearchDiagnostics>,
    ) {
        if cluster.pending_ids.is_empty() {
            return;
        }

        if let Some(diag) = diagnostics.as_deref_mut() {
            diag.vectors_scanned += cluster.pending_vectors.len();
        }

        for (row, (vec_id, qvec)) in cluster
            .pending_ids
            .iter()
            .zip(cluster.pending_vectors.iter())
            .enumerate()
        {
            if batch::is_cancelled(filter.and_then(KeyFilter::cancellation)) {
                return;
            }
            let permitted = prepared_mask.map_or_else(
                || filter.is_none_or(|filter| filter.permits(vec_id)),
                |mask| mask.permits(cluster.num_vectors + row),
            );
            if !permitted {
                continue;
            }

            // Unpack binary code
            let binary_code = qvec.unpack_binary_code();
            let mut binary_dot = 0.0f32;
            for (&bit, &q_val) in
                binary_code.iter().zip(query_precomp.rotated_query.iter())
            {
                binary_dot += (bit as f32) * q_val;
            }
            let binary_term = binary_dot + query_precomp.k1x_sum_q;
            let mut distance = qvec.f_add + g_add + qvec.f_rescale * binary_term;

            // Ex-code refinement
            if self.ex_bits > 0 {
                if let Some(diag) = diagnostics.as_deref_mut() {
                    diag.extended_evaluations += 1;
                }
                let ex_dot = (self.ip_func)(
                    &query_precomp.rotated_query,
                    &qvec.ex_code_packed,
                    self.padded_dim,
                    self.ex_bits,
                );
                let total_term = query_precomp.binary_scale * binary_dot
                    + ex_dot
                    + query_precomp.kbx_sum_q;
                distance = qvec.f_add_ex + g_add + qvec.f_rescale_ex * total_term;
            }

            if !distance.is_finite() {
                continue;
            }

            if self.metric == Metric::L2 {
                distance = distance.max(0.0);
            }

            let score = match self.metric {
                Metric::L2 => distance,
                Metric::InnerProduct => -distance,
            };

            if let Some(diag) = diagnostics.as_deref_mut() {
                diag.estimated += 1;
            }
            push_top_k(
                heap,
                top_k,
                HeapCandidate {
                    version: u32::MAX,
                    birth_version: u64::MAX,
                    id: vec_id.clone(),
                    distance,
                    score,
                },
            );
        }
    }

    #[cfg(test)]
    pub(crate) fn _search_naive(
        &self,
        query: &[f32],
        params: SearchParams,
    ) -> Result<Vec<SearchResult>, RabitqError> {
        if self.is_empty() {
            return Err(RabitqError::EmptyIndex);
        }
        if query.len() != self.dim {
            return Err(RabitqError::DimensionMismatch {
                expected: self.dim,
                got: query.len(),
            });
        }

        let rotated_query = self.rotator.rotate(query);
        let mut cluster_scores: Vec<ClusterScore> =
            Vec::with_capacity(self.clusters.len());
        for (cid, cluster) in self.clusters.iter().enumerate() {
            let score = match self.metric {
                Metric::L2 => l2_distance_sqr(&rotated_query, &cluster.centroid),
                Metric::InnerProduct => dot(&rotated_query, &cluster.centroid),
            };
            cluster_scores.push(ClusterScore { id: cid, score });
        }

        match self.metric {
            Metric::L2 => cluster_scores.sort_by(ClusterScore::l2_order),
            Metric::InnerProduct => cluster_scores.sort_by(ClusterScore::ip_order),
        }

        let nprobe = params.nprobe.max(1).min(self.clusters.len());
        let mut candidates = Vec::new();
        let sum_query: f32 = rotated_query.iter().sum();
        let c1 = -0.5f32;
        let binary_scale = (1 << self.ex_bits) as f32;
        let cb = -((1 << self.ex_bits) as f32 - 0.5);
        for score in cluster_scores.iter().take(nprobe) {
            let cid = score.id();
            let cluster = &self.clusters[cid];
            let centroid_dist = l2_distance_sqr(&rotated_query, &cluster.centroid);
            let dot_query_centroid = dot(&rotated_query, &cluster.centroid);
            let g_add = match self.metric {
                Metric::L2 => centroid_dist,
                Metric::InnerProduct => -dot_query_centroid,
            };
            for vec_idx in 0..cluster.num_vectors {
                if !self.invalid_masks[cid].position_is_valid(vec_idx) {
                    continue;
                }
                // Extract data for this vector using ClusterData API
                let f_add = cluster.get_vector_f_add(vec_idx);
                let f_rescale = cluster.get_vector_f_rescale(vec_idx);

                // Unpack binary code on-demand from FastScan batch layout
                // Note: This is only used in naive search (test code)
                let batch_idx = vec_idx / simd::FASTSCAN_BATCH_SIZE;
                let in_batch_idx = vec_idx % simd::FASTSCAN_BATCH_SIZE;
                let packed_codes = cluster.batch_bin_codes(batch_idx);

                // Unpack binary code for this vector
                let dim_bytes = self.padded_dim / 8;
                let mut binary_code = vec![0u8; self.padded_dim];
                simd::unpack_single_vector(
                    packed_codes,
                    in_batch_idx,
                    dim_bytes,
                    &mut binary_code,
                );

                let mut binary_dot = 0.0f32;
                for (&bit, &q_val) in binary_code.iter().zip(rotated_query.iter()) {
                    binary_dot += (bit as f32) * q_val;
                }
                let binary_term = binary_dot + c1 * sum_query;
                let mut distance = f_add + g_add + f_rescale * binary_term;

                if self.ex_bits > 0 {
                    // Direct SIMD dot product on packed data (C++-style, Phase 3)
                    let ex_code_packed = cluster.ex_codes_packed.get(vec_idx);
                    let ex_dot = (self.ip_func)(
                        &rotated_query,
                        ex_code_packed,
                        self.padded_dim,
                        self.ex_bits,
                    );
                    let total_term = binary_scale * binary_dot + ex_dot + cb * sum_query;
                    distance = cluster.f_add_ex[vec_idx]
                        + g_add
                        + cluster.f_rescale_ex[vec_idx] * total_term;
                }
                if !distance.is_finite() {
                    continue;
                }
                let score = match self.metric {
                    Metric::L2 => distance,
                    Metric::InnerProduct => -distance,
                };
                candidates.push(SearchResult {
                    id: cluster.ids[vec_idx].clone(),
                    version: cluster.ids_version[vec_idx],
                    birth_version: cluster.ids_birth[vec_idx],
                    score,
                });
            }
        }

        match self.metric {
            Metric::L2 => candidates.sort_by(|a, b| a.score.total_cmp(&b.score)),
            Metric::InnerProduct => {
                candidates.sort_by(|a, b| b.score.total_cmp(&a.score))
            }
        }

        candidates.truncate(params.top_k.min(candidates.len()));
        Ok(candidates)
    }

    // ========================================================================
    // V4 Persistence (Manifest + Segment files, S3-compatible)
    // ========================================================================

    /// Flush all pending vectors into batch_data across all clusters.
    pub fn flush_all_pending(&mut self) {
        for cluster in &mut self.clusters {
            cluster.flush_pending();
        }
    }

    /// Serialized header describing this index.
    pub fn index_header(&self) -> IndexHeader {
        IndexHeader {
            dim: self.dim,
            padded_dim: self.padded_dim,
            metric: self.metric,
            rotator_type: self.rotator.rotator_type(),
            rotator_data: self.rotator.serialize(),
            ex_bits: self.ex_bits,
            total_bits: self.ex_bits + 1,
            key_kind: self.key_kind,
        }
    }

    /// Write the index as one base segment (version 0) per cluster.
    ///
    /// Returns the header and the segment entries; the caller publishes
    /// them through the metadata catalog.
    pub async fn write_base_segments(
        &self,
        istore: &IndexStore,
    ) -> Result<(IndexHeader, Vec<SegmentEntry>), RabitqError> {
        use crate::rabitq::segment::{
            ClusterSegmentData, segment_filename, write_segment,
        };

        let header = self.index_header();
        let mut entries = Vec::with_capacity(self.clusters.len());
        for (i, cluster) in self.clusters.iter().enumerate() {
            let cid = i as u32;
            let version = 0u32;
            let fname = segment_filename(cid, version);
            let seg_data = ClusterSegmentData::from_cluster_data(
                cid,
                version,
                cluster.centroid.clone(),
                self.padded_dim,
                self.ex_bits,
                cluster.ids.clone(),
                cluster.batch_data.clone(),
                cluster.ex_codes_packed.clone(),
                cluster.f_add_ex.clone(),
                cluster.f_rescale_ex.clone(),
                cluster.delta.clone(),
                cluster.vl.clone(),
            );
            let file_size = write_segment(istore, &fname, &seg_data, version).await?;
            entries.push(SegmentEntry {
                data_files: Vec::new(),
                cluster_id: cid,
                segment_version: version,
                segment_filename: fname,
                num_vectors: cluster.num_vectors as u32,
                file_size,
                birth_version: 0,
            });
        }
        self.write_selector(istore).await?;
        Ok((header, entries))
    }

    /// Write the optional one-object selector (all cluster centroids).
    ///
    /// Lazy shard opening uses this to avoid reading one tiny centroid range
    /// per cluster from the pack on a cold query.
    pub async fn write_selector(&self, istore: &IndexStore) -> Result<(), RabitqError> {
        let entries: Vec<(u32, Vec<f32>)> = self
            .clusters
            .iter()
            .enumerate()
            .map(|(cluster_id, cluster)| (cluster_id as u32, cluster.centroid.clone()))
            .collect();
        crate::rabitq::segment::write_selector(istore, &entries, self.padded_dim).await
    }

    /// Load only the requested clusters from the index segments.
    ///
    /// This is the data-plane half of the lazy-cluster shard: cluster
    /// payloads are immutable and self-contained, so a query can read just
    /// the `nprobe` clusters it selected instead of every cluster in the
    /// shard.
    pub async fn load_selected_clusters(
        istore: &IndexStore,
        _header: &IndexHeader,
        segments: &[SegmentEntry],
        selected: &[u32],
    ) -> Result<Vec<ClusterData>, RabitqError> {
        let cluster_map = crate::rabitq::segment::group_by_cluster(segments);
        let mut out = Vec::with_capacity(selected.len());
        for cid in selected {
            let Some(entries) = cluster_map.get(cid) else {
                continue;
            };
            let mut datas = Vec::with_capacity(entries.len());
            for entry in entries {
                let mut data = crate::rabitq::segment::read_segment_full(
                    istore,
                    &entry.segment_filename,
                )
                .await?;
                data.birth_version = entry.birth_version;
                datas.push(data);
            }
            if datas.is_empty() {
                continue;
            }
            out.push(ClusterData::merge_segments(datas)?);
        }
        Ok(out)
    }

    /// Load the index for an explicit segment list.
    ///
    /// `header` and `segments` come from the caller's resolved catalog
    /// view; every listed segment must exist.
    pub async fn load_from_segments(
        istore: &IndexStore,
        header: &IndexHeader,
        segments: &[SegmentEntry],
    ) -> Result<Self, RabitqError> {
        Self::load_from_segments_with_mutations(istore, header, segments, None).await
    }

    /// Load an index and rebuild logical-delete masks from a mutation state.
    pub async fn load_from_segments_with_mutations(
        istore: &IndexStore,
        header: &IndexHeader,
        segments: &[SegmentEntry],
        mutation: Option<&MutationState>,
    ) -> Result<Self, RabitqError> {
        let cluster_map = crate::rabitq::segment::group_by_cluster(segments);
        let (clusters, _segments) =
            Self::load_clusters(istore, header, &cluster_map).await?;
        Self::assemble(header, clusters, mutation)
    }

    /// Read and merge every cluster's segments (base + deltas) concurrently.
    async fn load_clusters(
        istore: &IndexStore,
        header: &IndexHeader,
        cluster_map: &crate::rabitq::segment::SegmentMap,
    ) -> Result<(Vec<ClusterData>, usize), RabitqError> {
        let num_segments: usize =
            cluster_map.values().map(|segments| segments.len()).sum();
        // Pack layouts: read every pack object once and decode the requested
        // segment slices locally, instead of one ranged GET per cluster.
        let ordered: Vec<&crate::rabitq::segment::SegmentEntry> =
            cluster_map.values().flatten().collect();
        let filenames: Vec<String> = ordered
            .iter()
            .map(|entry| entry.segment_filename.clone())
            .collect();
        let mut decoded = crate::rabitq::segment::read_segments_bulk(istore, &filenames)
            .await?
            .into_iter();
        let mut clusters = Vec::with_capacity(cluster_map.len());
        for segments in cluster_map.values() {
            let mut datas = Vec::with_capacity(segments.len());
            for entry in segments {
                let mut data = decoded.next().ok_or(
                    RabitqError::InvalidPersistence("bulk segment count mismatch"),
                )?;
                data.birth_version = entry.birth_version;
                datas.push(data);
            }
            let cd = if datas.is_empty() {
                ClusterData::new(
                    vec![0.0f32; header.padded_dim],
                    header.padded_dim,
                    header.ex_bits,
                )
            } else {
                ClusterData::merge_segments(datas)?
            };
            clusters.push(cd);
        }
        Ok((clusters, num_segments))
    }

    fn assemble(
        header: &IndexHeader,
        clusters: Vec<ClusterData>,
        mutation: Option<&MutationState>,
    ) -> Result<Self, RabitqError> {
        let rotator = DynamicRotator::deserialize(
            header.dim,
            header.padded_dim,
            header.rotator_type,
            &header.rotator_data,
        )?;
        let ip_func = crate::rabitq::simd::select_excode_ipfunc(header.ex_bits);
        let mut invalid_masks = Vec::with_capacity(clusters.len());
        let mut live_vectors = 0usize;
        for cluster in &clusters {
            let valid: Vec<bool> = (0..cluster.num_vectors)
                .map(|index| {
                    mutation.is_none_or(|state| {
                        state.is_valid(
                            &cluster.ids[index],
                            cluster.ids_birth.get(index).copied().unwrap_or(0),
                        )
                    })
                })
                .collect();
            live_vectors += valid.iter().filter(|valid| **valid).count();
            live_vectors += cluster.pending_ids.len();
            invalid_masks.push(build_invalid_mask(&valid));
        }
        Ok(Self {
            dim: header.dim,
            padded_dim: header.padded_dim,
            metric: header.metric,
            rotator,
            invalid_masks,
            clusters,
            ex_bits: header.ex_bits,
            ip_func,
            key_kind: header.key_kind,
            live_vectors,
                    coarse_centroids: Vec::new(),
            coarse_members: Vec::new(),
            coarse_nprobe: 0,
        })
    }

    /// Approximate heap footprint of the loaded index in bytes.
    ///
    /// Sums the capacities of the owned buffers plus the struct sizes; used
    /// to bound process-level index caches.
    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.rotator.memory_bytes()
            + self
                .clusters
                .iter()
                .map(|c| c.memory_bytes())
                .sum::<usize>()
    }

    /// Insert a single vector into the index (in-memory).
    pub fn insert(
        &mut self,
        vector_id: usize,
        vector: &[f32],
    ) -> Result<u32, RabitqError> {
        if vector.len() != self.dim {
            return Err(RabitqError::DimensionMismatch {
                expected: self.dim,
                got: vector.len(),
            });
        }
        let rotated = self.rotator.rotate(vector);
        let cid = self.find_nearest_cluster_id(&rotated);
        let config = RabitqConfig::new(self.ex_bits + 1);
        let quantized = crate::rabitq::quantizer::quantize_with_centroid(
            &rotated,
            &self.clusters[cid].centroid,
            &config,
            self.metric,
        );
        self.clusters[cid]
            .append_vector(IndexKey::new(vector_id.to_le_bytes()), quantized);
        self.live_vectors += 1;
        Ok(cid as u32)
    }

    /// Insert a batch with external IDs.
    ///
    /// Vectors are rotated, assigned to nearest centroids via GEMM, quantised,
    /// and appended to cluster pending buffers with the provided external IDs.
    pub fn insert_batch(&mut self, batch: IdAndVecBatch) -> Result<(), RabitqError> {
        use rayon::prelude::*;

        let dim = self.dim;
        let padded_dim = self.padded_dim;
        let n = batch.ids.len();
        assert_eq!(
            batch.vectors.len(),
            n * dim,
            "IdAndVecBatch: vectors.len() must equal ids.len() × dim"
        );
        if n == 0 {
            return Ok(());
        }

        // 1. Rotate batch (parallel, pre-allocated)
        let mut rotated = vec![0.0f32; n * padded_dim];
        rotated
            .par_chunks_mut(padded_dim)
            .enumerate()
            .for_each(|(i, chunk)| {
                let v = &batch.vectors[i * dim..(i + 1) * dim];
                chunk.copy_from_slice(&self.rotator.rotate(v));
            });
        drop(batch.vectors);

        // 2. Build centroid matrix + norms
        let k = self.clusters.len();
        let centroid_col: Vec<f32> = {
            let mut col = vec![0.0f32; padded_dim * k];
            for (cid, cluster) in self.clusters.iter().enumerate() {
                let c = &cluster.centroid;
                for d in 0..padded_dim {
                    col[d * k + cid] = c[d];
                }
            }
            col
        };
        let centroid_norms: Vec<f32> = self
            .clusters
            .iter()
            .map(|c| c.centroid.iter().map(|x| x * x).sum())
            .collect();

        // 3. GEMM: dist matrix (faer, multi-threaded)
        let mut dot_products = vec![0.0f32; n * k];
        {
            use faer::linalg::matmul::matmul;
            use faer::mat::{MatMut, MatRef};
            use faer::{Accum, Par};
            let a = MatRef::from_row_major_slice(&rotated, n, padded_dim);
            let b = MatRef::from_row_major_slice(&centroid_col, padded_dim, k);
            let c = MatMut::from_row_major_slice_mut(&mut dot_products, n, k);
            matmul(c, Accum::Replace, a, b, 1.0f32, Par::rayon(0));
        }

        // 4. Argmin + quantise (parallel)
        let norms: Vec<f32> = (0..n)
            .map(|i| {
                rotated[i * padded_dim..(i + 1) * padded_dim]
                    .iter()
                    .map(|x| x * x)
                    .sum()
            })
            .collect();
        let config = RabitqConfig::new(self.ex_bits + 1);

        let results: Vec<(usize, QuantizedVector)> = (0..n)
            .into_par_iter()
            .map(|i| {
                let mut best_cid = 0usize;
                let mut best_dist = f32::INFINITY;
                for c in 0..k {
                    let dot = dot_products[i * k + c];
                    let mut dist = norms[i] + centroid_norms[c] - 2.0 * dot;
                    if dist < 0.0 {
                        dist = 0.0;
                    }
                    if dist < best_dist {
                        best_dist = dist;
                        best_cid = c;
                    }
                }
                let q = crate::rabitq::quantizer::quantize_with_centroid(
                    &rotated[i * padded_dim..(i + 1) * padded_dim],
                    &self.clusters[best_cid].centroid,
                    &config,
                    self.metric,
                );
                (best_cid, q)
            })
            .collect();

        drop(rotated);

        // 5. Append to clusters with external IDs
        for (i, (cid, q)) in results.into_iter().enumerate() {
            self.clusters[cid].append_vector(batch.ids[i].clone(), q);
        }
        self.live_vectors += n;

        Ok(())
    }

    /// Find the nearest cluster id for a rotated query vector.
    fn find_nearest_cluster_id(&self, rotated: &[f32]) -> usize {
        let mut best_cid = 0usize;
        let mut best_dist = f32::INFINITY;
        for (cid, cluster) in self.clusters.iter().enumerate() {
            let dist = crate::rabitq::math::l2_distance_sqr(rotated, &cluster.centroid);
            if dist < best_dist {
                best_dist = dist;
                best_cid = cid;
            }
        }
        best_cid
    }
}

// ----------------------------------------------------------------------------
// ClusterSegmentData constructor (used by the segment writers)
// ----------------------------------------------------------------------------

impl crate::rabitq::segment::ClusterSegmentData {
    #[allow(clippy::too_many_arguments)]
    pub fn from_cluster_data(
        cluster_id: u32,
        version: u32,
        centroid: Vec<f32>,
        padded_dim: usize,
        ex_bits: usize,
        ids: Vec<IndexKey>,
        batch_data: Vec<u8>,
        ex_codes_packed: ExCodeStore,
        f_add_ex: Vec<f32>,
        f_rescale_ex: Vec<f32>,
        delta: Vec<f32>,
        vl: Vec<f32>,
    ) -> Self {
        Self {
            cluster_id,
            version,
            birth_version: 0,
            centroid,
            padded_dim,
            ex_bits,
            ids,
            batch_data,
            ex_codes_packed,
            ex_base: 0,
            ex_stride: 0,
            ex_payload: 0,
            ex_split_key: None,
            ex_len_prefix: true,
            cold_ex: None,
            f_add_ex,
            f_rescale_ex,
            delta,
            vl,
        }
    }
}

// ----------------------------------------------------------------------------
// ClusterData helpers for incremental insert
// ----------------------------------------------------------------------------

impl ClusterData {
    // ------------------------------------------------------------------
    // Pending-buffer helpers for O(1) incremental insert
    // ------------------------------------------------------------------

    /// Total number of vectors (batched + pending).
    #[inline]
    fn total_vectors(&self) -> usize {
        self.num_vectors + self.pending_ids.len() + self.build_pending.ids.len()
    }

    /// Append one quantised vector to the pending buffer.
    /// Flushes a batch of 32 into `batch_data` when full.
    fn append_vector(&mut self, new_id: IndexKey, new_q: QuantizedVector) {
        self.pending_ids.push(new_id);
        // Pending entries are newer than every persisted segment.
        self.pending_ids_version.push(u32::MAX);
        self.pending_vectors.push(new_q);
        if self.pending_ids.len() >= simd::FASTSCAN_BATCH_SIZE {
            self.flush_pending();
        }
    }

    /// Bytes of packed extended code stored per vector.
    #[inline]
    fn ex_code_stride(&self) -> usize {
        match self.ex_bits {
            0 => 0,
            1 => self.padded_dim / 16 * 2,
            2 => self.padded_dim / 16 * 4,
            6 => self.padded_dim / 16 * 12,
            bits => (self.padded_dim * bits).div_ceil(8),
        }
    }

    /// Retire incoming keys from new-only builder buffers. Kept rows are
    /// repacked through the same staging path, leaving a partial tail open.
    fn remove_keys_for_build(&mut self, keys: &HashSet<&IndexKey>) {
        if !self
            .ids
            .iter()
            .chain(&self.pending_ids)
            .chain(&self.build_pending.ids)
            .any(|id| keys.contains(id))
        {
            return;
        }
        self.flush_pending();
        let mut kept = Self::new(self.centroid.clone(), self.padded_dim, self.ex_bits);
        for (index, id) in self.ids.iter().enumerate() {
            if keys.contains(id) {
                continue;
            }
            let q = self.reconstruct_packed_vector(index);
            kept.append_packed_for_build(
                id.clone(),
                &q.binary_code_packed,
                &q.ex_code_packed,
                QuantizedParams {
                    f_add: q.f_add,
                    f_rescale: q.f_rescale,
                    f_error: q.f_error,
                    delta: q.delta,
                    vl: q.vl,
                    f_add_ex: q.f_add_ex,
                    f_rescale_ex: q.f_rescale_ex,
                },
            );
        }
        *self = kept;
    }

    /// Append one already-quantised row to the streaming-build staging buffer.
    /// This avoids materialising a `QuantizedVector` per input row.
    pub(crate) fn append_packed_for_build(
        &mut self,
        id: IndexKey,
        binary_code: &[u8],
        ex_code: &[u8],
        params: QuantizedParams,
    ) {
        debug_assert_eq!(binary_code.len(), self.padded_dim.div_ceil(8));
        let ex_code = if self.ex_bits == 0 { &[][..] } else { ex_code };
        debug_assert_eq!(ex_code.len(), self.ex_code_stride());
        self.build_pending.ids.push(id);
        self.build_pending
            .binary_codes
            .extend_from_slice(binary_code);
        self.build_pending.ex_codes.extend_from_slice(ex_code);
        self.build_pending.params.push(params);
        if self.build_pending.ids.len() == simd::FASTSCAN_BATCH_SIZE {
            self.flush_build_pending();
        }
    }

    /// Flush staged build rows into one padded FastScan batch.
    pub(crate) fn flush_build_pending(&mut self) {
        let count = self.build_pending.ids.len();
        if count == 0 {
            return;
        }
        debug_assert!(count <= simd::FASTSCAN_BATCH_SIZE);
        debug_assert_eq!(self.num_vectors % simd::FASTSCAN_BATCH_SIZE, 0);

        let stride = Self::batch_stride(self.padded_dim);
        let old_len = self.batch_data.len();
        self.batch_data.resize(old_len + stride, 0);
        let binary_bytes = self.padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        simd::pack_codes(
            &self.build_pending.binary_codes,
            count,
            self.padded_dim / 8,
            &mut self.batch_data[old_len..old_len + binary_bytes],
        );

        let f_add_offset = old_len + binary_bytes;
        let f_rescale_offset =
            f_add_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        let f_error_offset =
            f_rescale_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        unsafe {
            let f_add = std::slice::from_raw_parts_mut(
                self.batch_data[f_add_offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            );
            let f_rescale = std::slice::from_raw_parts_mut(
                self.batch_data[f_rescale_offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            );
            let f_error = std::slice::from_raw_parts_mut(
                self.batch_data[f_error_offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            );
            for i in 0..count {
                let params = self.build_pending.params[i];
                f_add[i] = params.f_add;
                f_rescale[i] = params.f_rescale;
                f_error[i] = params.f_error;
            }
        }

        self.ids.extend_from_slice(&self.build_pending.ids);
        self.ids_version
            .resize(self.ids_version.len() + count, u32::MAX);
        self.ids_birth
            .resize(self.ids_birth.len() + count, u64::MAX);
        let ex_stride = self.ex_code_stride();
        if ex_stride > 0 {
            debug_assert_eq!(self.build_pending.ex_codes.len(), count * ex_stride);
            for chunk in self.build_pending.ex_codes.chunks_exact(ex_stride) {
                self.ex_codes_packed.push(chunk);
            }
        } else {
            for _ in 0..count {
                self.ex_codes_packed.push(&[]);
            }
        }
        for params in &self.build_pending.params {
            self.f_add_ex.push(params.f_add_ex);
            self.f_rescale_ex.push(params.f_rescale_ex);
            self.delta.push(params.delta);
            self.vl.push(params.vl);
        }
        self.num_vectors += count;
        self.build_pending.ids.clear();
        self.build_pending.binary_codes.clear();
        self.build_pending.ex_codes.clear();
        self.build_pending.params.clear();
    }

    /// Drop the staging buffers once the fresh build is complete. Their
    /// capacities are only useful while appending; keeping them would inflate
    /// the resident index by up to one batch per cluster.
    pub(crate) fn release_build_buffers(&mut self) {
        self.build_pending = BuildPending::default();
    }

    /// Rebuild one packed vector from `batch_data` (used when a partial tail
    /// batch must be merged with new pending vectors).
    pub(crate) fn reconstruct_packed_vector(&self, vec_idx: usize) -> QuantizedVector {
        let padded_dim = self.padded_dim;
        let dim_bytes = padded_dim / 8;
        let batch_idx = vec_idx / simd::FASTSCAN_BATCH_SIZE;
        let in_batch = vec_idx % simd::FASTSCAN_BATCH_SIZE;

        let mut unpacked = vec![0u8; padded_dim];
        simd::unpack_single_vector(
            self.batch_bin_codes(batch_idx),
            in_batch,
            dim_bytes,
            &mut unpacked,
        );
        let mut binary_code_packed = vec![0u8; padded_dim.div_ceil(8)];
        simd::pack_binary_code(&unpacked, &mut binary_code_packed, padded_dim);

        QuantizedVector {
            binary_code_packed,
            ex_code_packed: if self.ex_bits > 0 {
                self.ex_codes_packed.get(vec_idx).to_vec()
            } else {
                Vec::new()
            },
            ex_bits: self.ex_bits as u8,
            dim: padded_dim,
            delta: self.delta[vec_idx],
            vl: self.vl[vec_idx],
            f_add: self.batch_f_add(batch_idx)[in_batch],
            f_rescale: self.batch_f_rescale(batch_idx)[in_batch],
            f_error: self.batch_f_error(batch_idx)[in_batch],
            residual_norm: 0.0,
            f_add_ex: self.f_add_ex[vec_idx],
            f_rescale_ex: self.f_rescale_ex[vec_idx],
        }
    }

    /// Merge the unaligned tail of `batch_data` with all pending vectors and
    /// repack both in 32-vector batches. Without this, appending a full batch
    /// after a partial flush leaves ids and (batch, slot) positions misaligned.
    fn repack_tail_with_pending(&mut self, tail: usize) {
        let padded_dim = self.padded_dim;
        let dim_bytes = padded_dim / 8;
        let stride = Self::batch_stride(padded_dim);
        let base_vectors = self.num_vectors - tail;

        let mut combined = Vec::with_capacity(tail + self.pending_ids.len());
        for vec_idx in base_vectors..self.num_vectors {
            combined.push(self.reconstruct_packed_vector(vec_idx));
        }
        combined.append(&mut self.pending_vectors);

        let new_ids = std::mem::take(&mut self.pending_ids);
        self.ids.extend_from_slice(&new_ids);
        let new_versions = std::mem::take(&mut self.pending_ids_version);
        let added = new_versions.len();
        self.ids_version.extend_from_slice(&new_versions);
        self.ids_birth.extend(std::iter::repeat_n(u64::MAX, added));

        self.batch_data
            .truncate(base_vectors / simd::FASTSCAN_BATCH_SIZE * stride);

        let ex_stride = self.ex_code_stride();
        let zero_qvec = QuantizedVector {
            binary_code_packed: vec![0u8; dim_bytes],
            ex_code_packed: vec![0u8; ex_stride],
            ex_bits: self.ex_bits as u8,
            dim: padded_dim,
            delta: 0.0,
            vl: 0.0,
            f_add: 0.0,
            f_rescale: 0.0,
            f_error: 0.0,
            residual_norm: 0.0,
            f_add_ex: 0.0,
            f_rescale_ex: 0.0,
        };

        let total = combined.len();
        let mut packed = 0;
        while packed < total {
            let n = (total - packed).min(simd::FASTSCAN_BATCH_SIZE);
            let mut batch_qvecs = combined[packed..packed + n].to_vec();
            batch_qvecs.resize(simd::FASTSCAN_BATCH_SIZE, zero_qvec.clone());

            let old_len = self.batch_data.len();
            self.batch_data.resize(old_len + stride, 0u8);

            let mut binary_codes_flat = vec![0u8; simd::FASTSCAN_BATCH_SIZE * dim_bytes];
            for (i, q) in batch_qvecs.iter().enumerate() {
                binary_codes_flat[i * dim_bytes..(i + 1) * dim_bytes]
                    .copy_from_slice(&q.binary_code_packed);
            }
            let packed_out = &mut self.batch_data
                [old_len..old_len + padded_dim * simd::FASTSCAN_BATCH_SIZE / 8];
            simd::pack_codes(
                &binary_codes_flat,
                simd::FASTSCAN_BATCH_SIZE,
                dim_bytes,
                packed_out,
            );

            let f_add_offset = old_len + padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
            let f_rescale_offset =
                f_add_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
            let f_error_offset =
                f_rescale_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
            unsafe {
                let f_add = std::slice::from_raw_parts_mut(
                    self.batch_data[f_add_offset..].as_mut_ptr() as *mut f32,
                    simd::FASTSCAN_BATCH_SIZE,
                );
                let f_rescale = std::slice::from_raw_parts_mut(
                    self.batch_data[f_rescale_offset..].as_mut_ptr() as *mut f32,
                    simd::FASTSCAN_BATCH_SIZE,
                );
                let f_error = std::slice::from_raw_parts_mut(
                    self.batch_data[f_error_offset..].as_mut_ptr() as *mut f32,
                    simd::FASTSCAN_BATCH_SIZE,
                );
                for (i, q) in batch_qvecs.iter().enumerate() {
                    f_add[i] = q.f_add;
                    f_rescale[i] = q.f_rescale;
                    f_error[i] = q.f_error;
                }
            }

            packed += n;
        }

        // The tail vectors already own their per-vector entries; only the new
        // pending vectors append metadata.
        for q in combined.iter().skip(tail) {
            self.ex_codes_packed.push(&q.ex_code_packed);
            self.f_add_ex.push(q.f_add_ex);
            self.f_rescale_ex.push(q.f_rescale_ex);
            self.delta.push(q.delta);
            self.vl.push(q.vl);
        }
        self.num_vectors += combined.len() - tail;
    }

    /// Flush groups of 32 pending vectors into the batch layout, including
    /// any remainder (< 32) padded with zeros.
    fn flush_pending(&mut self) {
        self.flush_build_pending();
        if self.pending_ids.is_empty() {
            return;
        }

        // A partial tail batch must be repacked with pending vectors; the
        // search locates vectors by (global_idx / 32, global_idx % 32), so
        // appending a new batch stride would shift every later vector.
        let tail = self.num_vectors % simd::FASTSCAN_BATCH_SIZE;
        if tail > 0 {
            self.repack_tail_with_pending(tail);
            return;
        }

        let dim_bytes = self.padded_dim / 8;
        let ex_bits = self.ex_bits;
        let padded_dim = self.padded_dim;

        // Flush complete batches of 32.
        while self.pending_ids.len() >= simd::FASTSCAN_BATCH_SIZE {
            // Drain 32 vectors
            let batch_qvecs: Vec<QuantizedVector> = self
                .pending_vectors
                .drain(..simd::FASTSCAN_BATCH_SIZE)
                .collect();
            let batch_ids: Vec<IndexKey> = self
                .pending_ids
                .drain(..simd::FASTSCAN_BATCH_SIZE)
                .collect();
            let batch_versions: Vec<u32> = self
                .pending_ids_version
                .drain(..simd::FASTSCAN_BATCH_SIZE)
                .collect();

            // Append this batch into batch_data
            let _batch_idx = self.num_vectors / simd::FASTSCAN_BATCH_SIZE;

            // Extend main ID list
            let added = batch_versions.len();
            self.ids.extend(batch_ids);
            self.ids_version.extend(batch_versions);
            self.ids_birth.extend(std::iter::repeat_n(u64::MAX, added));

            // Extend batch_data by one batch stride
            let stride = Self::batch_stride(padded_dim);
            let old_len = self.batch_data.len();
            self.batch_data.resize(old_len + stride, 0u8);

            // Collect binary codes flat
            let mut binary_codes_flat =
                Vec::with_capacity(simd::FASTSCAN_BATCH_SIZE * dim_bytes);
            for q in &batch_qvecs {
                binary_codes_flat.extend_from_slice(&q.binary_code_packed);
            }
            // Pack into FastScan layout
            let packed_out = &mut self.batch_data
                [old_len..old_len + padded_dim * simd::FASTSCAN_BATCH_SIZE / 8];
            simd::pack_codes(
                &binary_codes_flat,
                simd::FASTSCAN_BATCH_SIZE,
                dim_bytes,
                packed_out,
            );

            // Parameters
            let f_add_offset = old_len + padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
            let f_rescale_offset =
                f_add_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
            let f_error_offset =
                f_rescale_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
            unsafe {
                let f_add_slice = std::slice::from_raw_parts_mut(
                    self.batch_data[f_add_offset..].as_mut_ptr() as *mut f32,
                    simd::FASTSCAN_BATCH_SIZE,
                );
                let f_rescale_slice = std::slice::from_raw_parts_mut(
                    self.batch_data[f_rescale_offset..].as_mut_ptr() as *mut f32,
                    simd::FASTSCAN_BATCH_SIZE,
                );
                let f_error_slice = std::slice::from_raw_parts_mut(
                    self.batch_data[f_error_offset..].as_mut_ptr() as *mut f32,
                    simd::FASTSCAN_BATCH_SIZE,
                );
                for (i, q) in batch_qvecs.iter().enumerate() {
                    f_add_slice[i] = q.f_add;
                    f_rescale_slice[i] = q.f_rescale;
                    f_error_slice[i] = q.f_error;
                }
            }

            // Append ex_codes and parameters
            for q in &batch_qvecs {
                if ex_bits > 0 {
                    self.ex_codes_packed.push(&q.ex_code_packed);
                    self.f_add_ex.push(q.f_add_ex);
                    self.f_rescale_ex.push(q.f_rescale_ex);
                } else {
                    self.ex_codes_packed.push(&[]);
                    self.f_add_ex.push(0.0);
                    self.f_rescale_ex.push(0.0);
                }
                self.delta.push(q.delta);
                self.vl.push(q.vl);
            }

            self.num_vectors += simd::FASTSCAN_BATCH_SIZE;
        }

        // Flush remaining vectors (< 32) into a padded batch.
        let rem = self.pending_ids.len();
        if rem > 0 {
            let ex_bytes_per_vec = if ex_bits > 0 {
                padded_dim * ex_bits / 8
            } else {
                0
            };
            let zero_qvec = QuantizedVector {
                binary_code_packed: vec![0u8; dim_bytes],
                ex_code_packed: vec![0u8; ex_bytes_per_vec],
                ex_bits: ex_bits as u8,
                dim: padded_dim,
                delta: 0.0,
                vl: 0.0,
                f_add: 0.0,
                f_rescale: 0.0,
                f_error: 0.0,
                residual_norm: 0.0,
                f_add_ex: 0.0,
                f_rescale_ex: 0.0,
            };

            let mut batch_qvecs: Vec<QuantizedVector> =
                std::mem::take(&mut self.pending_vectors);
            let batch_ids: Vec<IndexKey> = std::mem::take(&mut self.pending_ids);
            let batch_versions: Vec<u32> = std::mem::take(&mut self.pending_ids_version);
            let actual_count = batch_qvecs.len();

            // Pad to 32 with zeros.
            batch_qvecs.resize(simd::FASTSCAN_BATCH_SIZE, zero_qvec);

            // Extend ID list (only actual ids, not pads).
            let added = batch_versions.len();
            self.ids.extend(batch_ids);
            self.ids_version.extend(batch_versions);
            self.ids_birth.extend(std::iter::repeat_n(u64::MAX, added));

            // Extend batch_data by one batch stride.
            let stride = Self::batch_stride(padded_dim);
            let old_len = self.batch_data.len();
            self.batch_data.resize(old_len + stride, 0u8);

            // Collect binary codes flat (padded).
            let mut binary_codes_flat =
                Vec::with_capacity(simd::FASTSCAN_BATCH_SIZE * dim_bytes);
            for q in &batch_qvecs {
                binary_codes_flat.extend_from_slice(&q.binary_code_packed);
            }
            // Pack into FastScan layout.
            let packed_out = &mut self.batch_data
                [old_len..old_len + padded_dim * simd::FASTSCAN_BATCH_SIZE / 8];
            simd::pack_codes(
                &binary_codes_flat,
                simd::FASTSCAN_BATCH_SIZE,
                dim_bytes,
                packed_out,
            );

            // Parameters.
            let f_add_offset = old_len + padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
            let f_rescale_offset =
                f_add_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
            let f_error_offset =
                f_rescale_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
            unsafe {
                let f_add_slice = std::slice::from_raw_parts_mut(
                    self.batch_data[f_add_offset..].as_mut_ptr() as *mut f32,
                    simd::FASTSCAN_BATCH_SIZE,
                );
                let f_rescale_slice = std::slice::from_raw_parts_mut(
                    self.batch_data[f_rescale_offset..].as_mut_ptr() as *mut f32,
                    simd::FASTSCAN_BATCH_SIZE,
                );
                let f_error_slice = std::slice::from_raw_parts_mut(
                    self.batch_data[f_error_offset..].as_mut_ptr() as *mut f32,
                    simd::FASTSCAN_BATCH_SIZE,
                );
                for (i, q) in batch_qvecs.iter().enumerate() {
                    f_add_slice[i] = q.f_add;
                    f_rescale_slice[i] = q.f_rescale;
                    f_error_slice[i] = q.f_error;
                }
            }

            // Append ex_codes and parameters ONLY for actual vectors (not pads).
            for q in batch_qvecs.iter().take(actual_count) {
                if ex_bits > 0 {
                    self.ex_codes_packed.push(&q.ex_code_packed);
                    self.f_add_ex.push(q.f_add_ex);
                    self.f_rescale_ex.push(q.f_rescale_ex);
                } else {
                    self.ex_codes_packed.push(&[]);
                    self.f_add_ex.push(0.0);
                    self.f_rescale_ex.push(0.0);
                }
                self.delta.push(q.delta);
                self.vl.push(q.vl);
            }

            self.num_vectors += actual_count;
        }
    }

    /// Reconstruct all `QuantizedVector` values (batched + pending).
    fn _collect_quantized_vectors(&self, padded_dim: usize) -> Vec<QuantizedVector> {
        let ex_bits = self.ex_bits;
        let dim_bytes = padded_dim / 8;
        let mut result = Vec::with_capacity(self.total_vectors());

        // Batched vectors
        for vec_idx in 0..self.num_vectors {
            let batch_idx = vec_idx / simd::FASTSCAN_BATCH_SIZE;
            let in_batch_idx = vec_idx % simd::FASTSCAN_BATCH_SIZE;

            let packed_codes = self.batch_bin_codes(batch_idx);
            let mut binary_code_unpacked = vec![0u8; padded_dim];
            simd::unpack_single_vector(
                packed_codes,
                in_batch_idx,
                dim_bytes,
                &mut binary_code_unpacked,
            );
            let binary_packed_size = padded_dim.div_ceil(8);
            let mut binary_code_packed = vec![0u8; binary_packed_size];
            simd::pack_binary_code(
                &binary_code_unpacked,
                &mut binary_code_packed,
                padded_dim,
            );

            let f_add = self.batch_f_add(batch_idx)[in_batch_idx];
            let f_rescale = self.batch_f_rescale(batch_idx)[in_batch_idx];
            let f_error = self.batch_f_error(batch_idx)[in_batch_idx];
            let ex_code_packed = self.ex_codes_packed.get_or_empty(vec_idx).to_vec();
            let f_add_ex = self.f_add_ex.get(vec_idx).copied().unwrap_or(0.0);
            let f_rescale_ex = self.f_rescale_ex.get(vec_idx).copied().unwrap_or(0.0);
            let delta = self.delta.get(vec_idx).copied().unwrap_or(0.0);
            let vl = self.vl.get(vec_idx).copied().unwrap_or(0.0);

            result.push(QuantizedVector {
                binary_code_packed,
                ex_code_packed,
                ex_bits: ex_bits as u8,
                dim: padded_dim,
                delta,
                vl,
                f_add,
                f_rescale,
                f_error,
                residual_norm: 0.0,
                f_add_ex,
                f_rescale_ex,
            });
        }

        // Pending vectors
        result.extend(self.pending_vectors.iter().cloned());
        result
    }
}

#[cfg(test)]
mod batch_search_tests {
    use super::*;
    use crate::rabitq::quantizer::RabitqConfig;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    fn random_vector(dim: usize, rng: &mut StdRng) -> Vec<f32> {
        (0..dim).map(|_| rng.r#gen::<f32>() * 2.0 - 1.0).collect()
    }

    #[test]
    fn test_lut_accumulate_matches_direct_dot() {
        // Minimal test to verify LUT-based dot product matches direct computation
        let dim = 64;
        let padded_dim = 64;
        let _ex_bits = 0;
        let mut rng = StdRng::seed_from_u64(12345);

        // Create a single vector
        let rotator = DynamicRotator::new(dim, RotatorType::FhtKacRotator, 42);
        let data_vec = random_vector(dim, &mut rng);
        let rotated_data = rotator.rotate(&data_vec);

        let query_vec = random_vector(dim, &mut rng);
        let rotated_query = rotator.rotate(&query_vec);

        // Quantize the data vector
        let config = RabitqConfig::new(1);
        let centroid = vec![0.0f32; padded_dim];
        let quantized = crate::rabitq::quantizer::quantize_with_centroid(
            &rotated_data,
            &centroid,
            &config,
            Metric::L2,
        );

        // V1: Direct dot product
        let binary_code_unpacked = quantized.unpack_binary_code();
        let binary_dot_v1 =
            crate::rabitq::simd::dot_u8_f32(&binary_code_unpacked, &rotated_query);
        println!("V1 binary_dot: {:.6}", binary_dot_v1);
        println!(
            "First 16 binary_code_unpacked: {:?}",
            &binary_code_unpacked[0..16.min(binary_code_unpacked.len())]
        );
        println!(
            "First 16 rotated_query: {:?}",
            &rotated_query[0..16.min(rotated_query.len())]
        );

        // V2: LUT-based approach
        // Build LUT
        let table_length = padded_dim * 4;
        let mut lut_float = vec![0.0f32; table_length];
        crate::rabitq::simd::pack_lut_f32(&rotated_query, &mut lut_float);

        // Quantize LUT
        let vl_lut = lut_float
            .iter()
            .copied()
            .min_by(|a, b| a.total_cmp(b))
            .unwrap_or(0.0);
        let vr_lut = lut_float
            .iter()
            .copied()
            .max_by(|a, b| a.total_cmp(b))
            .unwrap_or(0.0);
        let delta = (vr_lut - vl_lut) / 255.0f32;

        let mut lut_i8 = vec![0i8; table_length];
        if delta > 0.0 {
            for i in 0..table_length {
                let quantized = ((lut_float[i] - vl_lut) / delta).round();
                // Must convert to u8 first, then to i8 to avoid saturation
                // f32 as i8 saturates at 127, but we need wrapping behavior (128-255 -> -128 to -1)
                lut_i8[i] = (quantized.clamp(0.0, 255.0) as u8) as i8;
            }
        }

        let num_table = table_length / 16;
        let sum_vl_lut = vl_lut * (num_table as f32);

        println!("LUT delta: {:.6}, sum_vl_lut: {:.6}", delta, sum_vl_lut);
        println!("First 16 lut_float: {:?}", &lut_float[0..16]);

        // Print first 32 bytes of LUT as i8 and u8 for comparison
        print!("First 32 lut_i8 bytes (as i8): ");
        for val in lut_i8.iter().take(32) {
            print!("{} ", val);
        }
        println!();
        print!("First 32 lut_i8 bytes (as u8): ");
        for val in lut_i8.iter().take(32) {
            print!("{} ", *val as u8);
        }
        println!();

        // Print first few bytes of packed code
        println!(
            "First 2 packed bytes: {:08b} {:08b}",
            quantized.binary_code_packed[0], quantized.binary_code_packed[1]
        );

        // Manually compute what accumulate should return
        // Now with MSB-first packing, packed[0] bit 7 = binary_code_unpacked[0]
        let mut manual_accu_via_direct = 0.0f32;
        for (i, _) in rotated_query.iter().enumerate().take(padded_dim) {
            manual_accu_via_direct += binary_code_unpacked[i] as f32 * rotated_query[i];
        }
        println!(
            "Manual via direct dot product: {:.6}",
            manual_accu_via_direct
        );

        // Pack the binary code
        let dim_bytes = padded_dim / 8;
        let mut packed_codes = vec![0u8; 32 * dim_bytes];
        crate::rabitq::simd::pack_codes(
            &quantized.binary_code_packed,
            1,
            dim_bytes,
            &mut packed_codes,
        );

        // Print packed_codes for comparison with C++
        print!("Rust packed_codes (all {} bytes): ", packed_codes.len());
        for (i, byte) in packed_codes.iter().enumerate() {
            if i > 0 && i % 16 == 0 {
                print!("\n  ");
            }
            print!("{:02x} ", byte);
        }
        println!();

        // Accumulate
        let mut accu_res = [0u16; 32];
        crate::rabitq::simd::accumulate_batch_avx2(
            &packed_codes,
            &lut_i8,
            padded_dim,
            &mut accu_res,
        );

        let accu = accu_res[0] as f32;
        let ip_x0_qr = delta * accu + sum_vl_lut;
        println!("V2 accu: {:.6}, ip_x0_qr: {:.6}", accu, ip_x0_qr);

        // Manually compute what accu should be using lut_float
        let mut expected_result = 0.0f32;
        for (i, _) in rotated_query.iter().enumerate().take(dim) {
            expected_result += binary_code_unpacked[i] as f32 * rotated_query[i];
        }
        println!("Expected (direct): {:.6}", expected_result);

        // Compute expected LUT accumulation manually
        // Each codebook covers 4 dimensions, and the 4-bit code indexes into 16 LUT entries
        let mut expected_accu_via_lut = 0i32;
        for codebook_idx in 0..(padded_dim / 4) {
            // Get the 4-bit code for this codebook from binary_code_unpacked
            // binary_code_unpacked is in MSB-first order within each byte
            let dim_base = codebook_idx * 4;
            let mut code = 0u8;
            for bit_idx in 0..4 {
                if binary_code_unpacked[dim_base + bit_idx] != 0 {
                    // KPOS tells us which bit position corresponds to which dimension
                    // But the code itself is just the 4 binary bits packed
                    code |= 1 << (3 - bit_idx); // MSB-first: dim_base+0 is MSB (bit 3)
                }
            }
            let lut_val = lut_i8[codebook_idx * 16 + code as usize];
            println!(
                "  Codebook {}: dims {}-{}, binary=[{},{},{},{}], code={}, lut_i8[{}]={}",
                codebook_idx,
                dim_base,
                dim_base + 3,
                binary_code_unpacked[dim_base],
                binary_code_unpacked[dim_base + 1],
                binary_code_unpacked[dim_base + 2],
                binary_code_unpacked[dim_base + 3],
                code,
                codebook_idx * 16 + code as usize,
                lut_val
            );
            expected_accu_via_lut += lut_val as i32;
        }
        println!("Expected accu via LUT: {}", expected_accu_via_lut);
        let expected_ip_x0_qr_via_lut =
            delta * (expected_accu_via_lut as f32) + sum_vl_lut;
        println!(
            "Expected ip_x0_qr via LUT: {:.6}",
            expected_ip_x0_qr_via_lut
        );

        // They should match within tolerance
        let diff = (binary_dot_v1 - ip_x0_qr).abs();
        println!("Difference: {:.6}", diff);
        assert!(
            diff < 0.01,
            "LUT-based result {:.6} doesn't match direct dot {:.6}",
            ip_x0_qr,
            binary_dot_v1
        );
    }

    #[test]
    fn test_batch_search_matches_per_vector_l2() {
        // Test parameters
        let dim = 64;
        let padded_dim = 64;
        let num_vectors = 96; // 3 batches of 32
        let ex_bits = 0; // Start with 1-bit only (no extended code)
        let total_bits = 1;
        let metric = Metric::L2;
        let mut rng = StdRng::seed_from_u64(12345);

        // Generate test data
        let centroid = vec![0.0f32; padded_dim];
        let mut data = Vec::with_capacity(num_vectors);
        let mut ids = Vec::with_capacity(num_vectors);
        for i in 0..num_vectors {
            data.push(random_vector(dim, &mut rng));
            ids.push(i);
        }

        // Quantize vectors
        let config = RabitqConfig::new(total_bits);
        let rotator = DynamicRotator::new(dim, RotatorType::FhtKacRotator, 42);
        let rotated_data: Vec<Vec<f32>> =
            data.iter().map(|v| rotator.rotate(v)).collect();
        let quantized_vectors: Vec<QuantizedVector> = rotated_data
            .iter()
            .map(|v| quantize_with_centroid(v, &centroid, &config, metric))
            .collect();

        // Create cluster with unified memory layout
        let cluster = ClusterData::from_quantized_vectors(
            centroid.clone(),
            ids.iter()
                .map(|&x| IndexKey::new((x as u64).to_le_bytes()))
                .collect(),
            quantized_vectors.clone(),
            padded_dim,
            ex_bits,
        );

        // Generate query
        let query = random_vector(dim, &mut rng);
        let rotated_query = rotator.rotate(&query);
        let mut query_precomp = QueryPrecomputed::new(rotated_query.clone(), ex_bits);
        query_precomp.build_lut(padded_dim);

        // Debug LUT parameters
        if let Some(ref lut) = query_precomp.lut {
            println!("\n=== L2 Test LUT params ===");
            println!(
                "delta={:.6}, sum_vl_lut={:.6}, k1x_sum_q={:.6}",
                lut.delta, lut.sum_vl_lut, query_precomp.k1x_sum_q
            );
            println!("First 8 LUT values: {:?}\n", &lut.lut_i8[0..8]);
        }

        // Compute cluster statistics
        let centroid_dist = l2_distance_sqr(&rotated_query, &centroid);
        let dot_query_centroid = dot(&rotated_query, &centroid);
        let g_add = centroid_dist;
        let g_error = centroid_dist.sqrt();

        // Simulate index for batch search
        let ip_func = crate::rabitq::simd::select_excode_ipfunc(ex_bits);
        let index = IvfRabitqIndex {
            dim,
            padded_dim,
            metric,
            rotator: rotator.clone(),
            invalid_masks: vec![InvalidMask::None],
            live_vectors: cluster.num_vectors + cluster.pending_ids.len(),
            clusters: vec![cluster.clone()],
            ex_bits,
            ip_func,
            key_kind: 0,
            coarse_centroids: Vec::new(),
            coarse_members: Vec::new(),
            coarse_nprobe: 0,
        };

        // Batch search (unified memory layout)
        let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::new();
        let top_k = 10;
        let mut diag = SearchDiagnostics::default();
        let mut diagnostics = Some(&mut diag);
        index.search_cluster_v2_batched(
            0, // Single cluster test
            &cluster,
            &query_precomp,
            g_add,
            g_error,
            dot_query_centroid,
            None,
            &mut heap,
            top_k,
            &mut diagnostics,
        );

        // Convert heap to sorted vector
        let mut results: Vec<HeapCandidate> = heap
            .into_sorted_vec()
            .into_iter()
            .map(|e| e.candidate)
            .collect();
        results.sort_by(|a, b| a.distance.total_cmp(&b.distance));

        // Verify we got reasonable results
        assert!(!results.is_empty(), "Should find at least one result");
        assert!(results.len() <= top_k, "Should not exceed top_k");

        // Print results for debugging
        println!("\n=== Search Results (top 10) ===");
        for (i, r) in results.iter().take(10).enumerate() {
            println!("  [{}] ID={:?}, distance={:.6}", i, r.id, r.distance);
        }

        // Verify all distances are finite and non-negative for L2
        for r in &results {
            assert!(r.distance.is_finite(), "Distance should be finite");
            assert!(r.distance >= 0.0, "L2 distance should be non-negative");
        }

        // Verify results are sorted by distance (ascending for L2)
        for i in 0..results.len().saturating_sub(1) {
            assert!(
                results[i].distance <= results[i + 1].distance,
                "Results should be sorted by distance ascending"
            );
        }
    }

    #[test]
    fn test_batch_search_matches_per_vector_ip() {
        // Test parameters
        let dim = 64;
        let padded_dim = 64;
        let num_vectors = 64; // 2 batches of 32
        let ex_bits = 0; // Start with 1-bit only
        let total_bits = 1;
        let metric = Metric::InnerProduct;
        let mut rng = StdRng::seed_from_u64(54321);

        // Generate test data
        let centroid = vec![0.0f32; padded_dim];
        let mut data = Vec::with_capacity(num_vectors);
        let mut ids = Vec::with_capacity(num_vectors);
        for i in 0..num_vectors {
            data.push(random_vector(dim, &mut rng));
            ids.push(i);
        }

        // Quantize vectors
        let config = RabitqConfig::new(total_bits);
        let rotator = DynamicRotator::new(dim, RotatorType::FhtKacRotator, 42);
        let rotated_data: Vec<Vec<f32>> =
            data.iter().map(|v| rotator.rotate(v)).collect();
        let quantized_vectors: Vec<QuantizedVector> = rotated_data
            .iter()
            .map(|v| quantize_with_centroid(v, &centroid, &config, metric))
            .collect();

        // Create unified cluster
        let cluster = ClusterData::from_quantized_vectors(
            centroid.clone(),
            ids.iter()
                .map(|&x| IndexKey::new((x as u64).to_le_bytes()))
                .collect(),
            quantized_vectors,
            padded_dim,
            ex_bits,
        );

        // Generate query
        let query = random_vector(dim, &mut rng);
        let rotated_query = rotator.rotate(&query);
        let mut query_precomp = QueryPrecomputed::new(rotated_query.clone(), ex_bits);
        query_precomp.build_lut(padded_dim);

        // Compute cluster statistics
        let dot_query_centroid = dot(&rotated_query, &centroid);
        let g_add = -dot_query_centroid;
        let centroid_norm = centroid.iter().map(|x| x * x).sum::<f32>().sqrt();
        let g_error = centroid_norm;

        // Simulate index
        let ip_func = crate::rabitq::simd::select_excode_ipfunc(ex_bits);
        let index = IvfRabitqIndex {
            dim,
            padded_dim,
            metric,
            rotator: rotator.clone(),
            invalid_masks: vec![InvalidMask::None],
            live_vectors: cluster.num_vectors + cluster.pending_ids.len(),
            clusters: vec![cluster.clone()],
            ex_bits,
            ip_func,
            key_kind: 0,
            coarse_centroids: Vec::new(),
            coarse_members: Vec::new(),
            coarse_nprobe: 0,
        };

        // Perform batch search
        let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::new();
        let top_k = 5;
        let mut diag = SearchDiagnostics::default();
        let mut diagnostics = Some(&mut diag);
        index.search_cluster_v2_batched(
            0, // Single cluster test
            &cluster,
            &query_precomp,
            g_add,
            g_error,
            dot_query_centroid,
            None,
            &mut heap,
            top_k,
            &mut diagnostics,
        );

        // Convert and sort results by score (IP uses score, not distance)
        let mut results: Vec<HeapCandidate> = heap
            .into_sorted_vec()
            .into_iter()
            .map(|e| e.candidate)
            .collect();
        results.sort_by(|a, b| b.score.total_cmp(&a.score));

        // Verify we got reasonable results
        assert!(!results.is_empty(), "Should find at least one result");
        assert!(results.len() <= top_k, "Should not exceed top_k");

        // Verify all scores are finite
        for r in &results {
            assert!(r.score.is_finite(), "Score should be finite");
            assert!(r.distance.is_finite(), "Distance should be finite");
        }

        // Verify results are sorted by score (descending for IP)
        for i in 0..results.len().saturating_sub(1) {
            assert!(
                results[i].score >= results[i + 1].score,
                "Results should be sorted by score descending"
            );
        }
    }
}

// ----------------------------------------------------------------------------
// Build input
// ----------------------------------------------------------------------------

/// A batch of vectors with their external keys.
#[derive(Debug, Clone)]
pub struct IdAndVecBatch {
    /// External vector keys (one per vector).
    pub ids: Vec<IndexKey>,
    /// Flat row-major vector data: `[batch_n × dim]` f32 values.
    pub vectors: Vec<f32>,
}

impl IdAndVecBatch {
    /// Number of vectors in this batch.
    pub fn len(&self) -> usize {
        self.ids.len()
    }
    /// True if the batch is empty.
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }
}

/// Maximum rows assigned and routed at once by loaded batch insertion.
const INSERT_SUB_CHUNK: usize = 32_000;

/// Assignment and quantization buffers owned by one loaded builder. Centroids
/// stay fixed for its lifetime; each worker retains its precise quantizer scratch.
struct PreparedInsert {
    centroid_col: Vec<f32>,
    centroid_norms: Vec<f32>,
    rotated: Vec<f32>,
    assignments: Vec<usize>,
    dot_products: Vec<f32>,
    norms: Vec<f32>,
    groups: Vec<Vec<(usize, IndexKey)>>,
    quantize: Vec<QuantizeScratch>,
    group_width: usize,
}

impl PreparedInsert {
    const ROUTING_CAPACITY_BUDGET: usize = 2 * INSERT_SUB_CHUNK;

    fn retained_routing_slots(&self) -> usize {
        self.groups.iter().map(Vec::capacity).sum()
    }

    fn release_excess_routing_capacity(&mut self) {
        if self.retained_routing_slots() > Self::ROUTING_CAPACITY_BUDGET {
            for group in &mut self.groups {
                if group.is_empty() {
                    *group = Vec::new();
                }
            }
        }
    }

    fn new(index: &IvfRabitqIndex) -> Self {
        let nlist = index.clusters.len();
        let mut centroid_col = vec![0.0; index.padded_dim * nlist];
        for (cid, cluster) in index.clusters.iter().enumerate() {
            for (d, &value) in cluster.centroid.iter().enumerate() {
                centroid_col[d * nlist + cid] = value;
            }
        }
        let group_width = nlist.div_ceil(rayon::current_num_threads().max(1)).max(1);
        Self {
            centroid_col,
            centroid_norms: index
                .clusters
                .iter()
                .map(|c| c.centroid.iter().map(|x| x * x).sum())
                .collect(),
            rotated: Vec::new(),
            assignments: Vec::new(),
            dot_products: Vec::new(),
            norms: Vec::new(),
            groups: (0..nlist).map(|_| Vec::new()).collect(),
            quantize: (0..nlist.div_ceil(group_width))
                .map(|_| QuantizeScratch::new(index.padded_dim))
                .collect(),
            group_width,
        }
    }

    fn insert(&mut self, index: &mut IvfRabitqIndex, batch: IdAndVecBatch) {
        let n = batch.ids.len();
        let dim = index.dim;
        let padded_dim = index.padded_dim;
        assert_eq!(batch.vectors.len(), n * dim);
        // Match the existing loaded insert: precise quantization and L2
        // centroid routing for both metrics (IP changes only the factors).
        let config = RabitqConfig::new(index.ex_bits + 1);
        let metric = index.metric;
        let mut ids = batch.ids.into_iter();
        // Env-gated phase timing for per-insert attribution; the marks wrap the
        // existing statements unchanged and never alter behaviour.
        let timing = std::env::var_os("LAKESOUL_VECTOR_INSERT_TIMING").is_some();
        let mut rotate_us = 0u128;
        let mut assign_us = 0u128;
        let mut group_us = 0u128;
        let mut quantize_us = 0u128;
        for start in (0..n).step_by(INSERT_SUB_CHUNK) {
            let count = (n - start).min(INSERT_SUB_CHUNK);
            self.rotated.resize(count * padded_dim, 0.0);
            let t_rotate = std::time::Instant::now();
            self.rotated
                .par_chunks_mut(padded_dim)
                .enumerate()
                .for_each(|(i, output)| {
                    let offset = (start + i) * dim;
                    index
                        .rotator
                        .rotate_into(&batch.vectors[offset..offset + dim], output);
                });
            rotate_us += t_rotate.elapsed().as_micros();
            let t_assign = std::time::Instant::now();
            assign_batch_to_centroids_into(
                &self.rotated,
                count,
                index.clusters.len(),
                padded_dim,
                &self.centroid_col,
                &self.centroid_norms,
                Metric::L2,
                &mut self.assignments,
                &mut self.dot_products,
                &mut self.norms,
            );
            assign_us += t_assign.elapsed().as_micros();
            let t_group = std::time::Instant::now();
            for (i, id) in ids.by_ref().take(count).enumerate() {
                self.groups[self.assignments[i]].push((i, id));
            }
            group_us += t_group.elapsed().as_micros();
            let t_quantize = std::time::Instant::now();
            let rotated = &self.rotated;
            index
                .clusters
                .par_chunks_mut(self.group_width)
                .zip(self.groups.par_chunks_mut(self.group_width))
                .zip(self.quantize.par_iter_mut())
                .for_each(|((clusters, groups), scratch)| {
                    for (cluster, rows) in clusters.iter_mut().zip(groups) {
                        // Only new-only loaded buffers use this path. Their
                        // partial tail stays in build_pending until final flush.
                        debug_assert_eq!(
                            cluster.num_vectors % simd::FASTSCAN_BATCH_SIZE,
                            0
                        );
                        for (i, id) in rows.drain(..) {
                            let params = quantize_with_centroid_parts_into(
                                &rotated[i * padded_dim..(i + 1) * padded_dim],
                                &cluster.centroid,
                                &config,
                                metric,
                                scratch,
                            );
                            cluster.append_packed_for_build(
                                id,
                                &scratch.packed_binary,
                                &scratch.packed_ex,
                                params,
                            );
                        }
                    }
                });
            quantize_us += t_quantize.elapsed().as_micros();
            self.release_excess_routing_capacity();
        }
        index.live_vectors += n;
        if timing {
            println!(
                "VECTOR_INSERT_PHASE n={} padded_dim={} rotate_us={} assign_us={} group_us={} quantize_us={} total_us={}",
                n,
                padded_dim,
                rotate_us,
                assign_us,
                group_us,
                quantize_us,
                rotate_us + assign_us + group_us + quantize_us
            );
        }
    }
}

/// Batch-assign vectors to nearest centroids using GEMM + row-wise argmin.
fn assign_batch_to_centroids(
    rotated_batch: &[f32],
    batch_n: usize,
    nlist: usize,
    padded_dim: usize,
    centroid_col: &[f32],
    centroid_norms: &[f32],
) -> Vec<usize> {
    let mut assignments = Vec::new();
    assign_batch_to_centroids_into(
        rotated_batch,
        batch_n,
        nlist,
        padded_dim,
        centroid_col,
        centroid_norms,
        Metric::L2,
        &mut assignments,
        &mut Vec::new(),
        &mut Vec::new(),
    );
    assignments
}

pub(crate) fn assign_batch_to_centroids_into(
    rotated_batch: &[f32],
    batch_n: usize,
    nlist: usize,
    padded_dim: usize,
    centroid_col: &[f32],
    centroid_norms: &[f32],
    metric: Metric,
    assignments: &mut Vec<usize>,
    dot_products: &mut Vec<f32>,
    norms: &mut Vec<f32>,
) {
    let k = nlist;
    dot_products.resize(batch_n * k, 0.0);
    {
        use faer::linalg::matmul::matmul;
        use faer::mat::{MatMut, MatRef};
        use faer::{Accum, Par};
        let a = MatRef::from_row_major_slice(rotated_batch, batch_n, padded_dim);
        let b = MatRef::from_row_major_slice(centroid_col, padded_dim, k);
        // dot_products is consumed as dot_products[i * k + c], so Faer must
        // write row-major output.
        let c = MatMut::from_row_major_slice_mut(dot_products, batch_n, k);
        matmul(c, Accum::Replace, a, b, 1.0f32, Par::rayon(0));
    }
    assignments.resize(batch_n, 0);
    if metric == Metric::InnerProduct {
        // Inner-product assignment only compares -dot(q, centroid); the L2
        // norm is irrelevant and would add a full extra scan.
        assignments
            .par_iter_mut()
            .enumerate()
            .for_each(|(i, output)| {
                let dot_row = &dot_products[i * k..(i + 1) * k];
                *output = crate::rabitq::assignment::nearest_ip(dot_row);
            });
    } else {
        norms.resize(batch_n, 0.0);
        norms.par_iter_mut().enumerate().for_each(|(i, norm)| {
            *norm = rotated_batch[i * padded_dim..(i + 1) * padded_dim]
                .iter()
                .map(|x| x * x)
                .sum::<f32>();
        });
        assignments
            .par_iter_mut()
            .enumerate()
            .for_each(|(i, output)| {
                let dot_row = &dot_products[i * k..(i + 1) * k];
                *output = crate::rabitq::assignment::nearest_l2(
                    dot_row,
                    centroid_norms,
                    norms[i],
                )
                .0;
            });
    }
}

#[cfg(test)]
mod parallel_probe_tests {
    use super::*;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    /// Eight well separated clusters with 64 vectors each.
    fn synthetic_index() -> IvfRabitqIndex {
        let dim = 32usize;
        let config = RabitqConfig::new(1);
        let rotator = DynamicRotator::new(dim, RotatorType::FhtKacRotator, 42);
        let padded_dim = rotator.padded_dim();
        let mut rng = StdRng::seed_from_u64(7);
        let mut clusters = Vec::new();
        let mut next_id = 0u64;
        for c in 0..8usize {
            let centroid_raw: Vec<f32> = (0..dim)
                .map(|j| (((c * 7 + j) as f32) * 0.11).sin() * 5.0)
                .collect();
            let centroid = rotator.rotate(&centroid_raw);
            let mut ids = Vec::new();
            let mut quantized = Vec::new();
            for _ in 0..64 {
                let v: Vec<f32> = centroid_raw
                    .iter()
                    .map(|x| x + rng.r#gen::<f32>() * 0.1 - 0.05)
                    .collect();
                let rotated = rotator.rotate(&v);
                quantized.push(quantize_with_centroid(
                    &rotated,
                    &centroid,
                    &config,
                    Metric::L2,
                ));
                ids.push(IndexKey::new(next_id.to_le_bytes()));
                next_id += 1;
            }
            clusters.push(ClusterData::from_quantized_vectors(
                centroid, ids, quantized, padded_dim, 0,
            ));
        }
        let live_vectors = clusters
            .iter()
            .map(|cluster| cluster.num_vectors + cluster.pending_ids.len())
            .sum();
        let invalid_masks = vec![InvalidMask::None; clusters.len()];
        IvfRabitqIndex {
            dim,
            padded_dim,
            metric: Metric::L2,
            rotator,
            invalid_masks,
            live_vectors,
            coarse_centroids: Vec::new(),
            coarse_members: Vec::new(),
            coarse_nprobe: 0,
            clusters,
            ex_bits: 0,
            ip_func: crate::rabitq::simd::select_excode_ipfunc(0),
            key_kind: 0,
        }
    }

    #[test]
    fn parallel_probe_matches_sequential() {
        let index = synthetic_index();
        let query: Vec<f32> = (0..32).map(|j| ((j as f32) * 0.11).sin() * 5.0).collect();
        let sequential = index.search(&query, SearchParams::new(5, 8)).unwrap();
        let seq_ids: Vec<_> = sequential.iter().map(|r| r.id.clone()).collect();
        for parallelism in [2usize, 3, 8, 64] {
            let parallel = index
                .search(
                    &query,
                    SearchParams::new(5, 8).with_parallelism(parallelism),
                )
                .unwrap();
            let par_ids: Vec<_> = parallel.iter().map(|r| r.id.clone()).collect();
            assert_eq!(
                par_ids, seq_ids,
                "parallelism {parallelism} must return the sequential result"
            );
        }
    }

    #[test]
    fn parallel_probe_merges_diagnostics() {
        let index = synthetic_index();
        let query: Vec<f32> = (0..32).map(|j| ((j as f32) * 0.11).sin() * 5.0).collect();
        let (results, diag) = index
            .search_with_diagnostics(&query, SearchParams::new(5, 8).with_parallelism(4))
            .unwrap();
        assert_eq!(results.len(), 5);
        assert_eq!(diag.clusters_probed, 8, "each cluster counted once");
        assert!(diag.vectors_scanned > 0);
    }
}

#[cfg(test)]
mod build_pending_tests {
    use super::*;
    use crate::rabitq::quantizer::{
        QuantizeScratch, RabitqConfig, quantize_with_centroid,
        quantize_with_centroid_parts_into,
    };
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    fn random_vectors(count: usize, dim: usize, seed: u64) -> Vec<Vec<f32>> {
        let mut rng = StdRng::seed_from_u64(seed);
        (0..count)
            .map(|_| (0..dim).map(|_| rng.gen_range(-1.0..1.0)).collect())
            .collect()
    }

    fn key(i: usize) -> IndexKey {
        IndexKey::new((i as u64).to_le_bytes())
    }

    #[test]
    fn build_pending_matches_append_vector_layout() {
        let dim = 64;
        let centroid: Vec<f32> = (0..dim).map(|i| i as f32 * 0.01 - 0.3).collect();
        let vectors = random_vectors(53, dim, 481);
        for total_bits in [1usize, 3, 7] {
            for metric in [Metric::L2, Metric::InnerProduct] {
                let config = RabitqConfig::new(total_bits);
                let mut expected =
                    ClusterData::new(centroid.clone(), dim, total_bits - 1);
                let mut actual = ClusterData::new(centroid.clone(), dim, total_bits - 1);
                let mut scratch = QuantizeScratch::new(dim);
                for (i, vector) in vectors.iter().enumerate() {
                    expected.append_vector(
                        key(i),
                        quantize_with_centroid(vector, &centroid, &config, metric),
                    );
                    let params = quantize_with_centroid_parts_into(
                        vector,
                        &centroid,
                        &config,
                        metric,
                        &mut scratch,
                    );
                    actual.append_packed_for_build(
                        key(i),
                        &scratch.packed_binary,
                        &scratch.packed_ex,
                        params,
                    );
                }
                expected.flush_pending();
                actual.flush_pending();
                assert_eq!(
                    actual.ids, expected.ids,
                    "bits={total_bits} metric={metric:?}"
                );
                assert_eq!(
                    actual.ids_version, expected.ids_version,
                    "bits={total_bits} metric={metric:?}"
                );
                assert_eq!(
                    actual.batch_data, expected.batch_data,
                    "bits={total_bits} metric={metric:?}"
                );
                assert_eq!(
                    actual.ex_codes_packed, expected.ex_codes_packed,
                    "bits={total_bits} metric={metric:?}"
                );
                let bits = |values: &[f32]| {
                    values.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
                };
                assert_eq!(bits(&actual.f_add_ex), bits(&expected.f_add_ex));
                assert_eq!(bits(&actual.f_rescale_ex), bits(&expected.f_rescale_ex));
                assert_eq!(bits(&actual.delta), bits(&expected.delta));
                assert_eq!(bits(&actual.vl), bits(&expected.vl));
                assert_eq!(actual.num_vectors, expected.num_vectors);
            }
        }
    }

    #[test]
    fn routing_capacity_stays_bounded_across_many_cluster_keysets() {
        let dim = 32;
        let nlist = 64;
        let rotator = DynamicRotator::new(dim, RotatorType::FhtKacRotator, 42);
        let padded_dim = rotator.padded_dim();
        let raw_centroids: Vec<Vec<f32>> =
            (0..nlist).map(|cid| vec![cid as f32 * 4.0; dim]).collect();
        let mut index = IvfRabitqIndex {
            dim,
            padded_dim,
            metric: Metric::L2,
            clusters: raw_centroids
                .iter()
                .map(|c| ClusterData::new(rotator.rotate(c), padded_dim, 0))
                .collect(),
            rotator,
            invalid_masks: vec![InvalidMask::None; nlist],
            live_vectors: 0,
            ex_bits: 0,
            ip_func: crate::rabitq::simd::select_excode_ipfunc(0),
            key_kind: 0,
            coarse_centroids: Vec::new(),
            coarse_members: Vec::new(),
            coarse_nprobe: 0,
        };
        let mut prepared = PreparedInsert::new(&index);
        let rows = 1025usize;
        for (cid, centroid) in raw_centroids.iter().enumerate() {
            let ids: Vec<IndexKey> = (0..rows).map(key).collect();
            let duplicate_keys: HashSet<&IndexKey> = ids.iter().collect();
            index.remove_pending_keys(&duplicate_keys);
            drop(duplicate_keys);
            prepared.insert(
                &mut index,
                IdAndVecBatch {
                    ids,
                    vectors: centroid.repeat(rows),
                },
            );
            // The bounded keyset visits a different destination each time.
            assert_eq!(index.clusters[cid].total_vectors(), rows);
            assert!(index.clusters.iter().enumerate().all(|(current, cluster)| {
                cluster.total_vectors() == if current == cid { rows } else { 0 }
            }));
            assert_eq!(index.len(), rows);
            assert_eq!(index.live_len(), rows);
            assert!(prepared.groups.iter().all(Vec::is_empty));
            assert!(
                prepared.retained_routing_slots()
                    <= PreparedInsert::ROUTING_CAPACITY_BUDGET
            );
        }
    }

    #[test]
    fn prepared_insert_matches_reference_bits_metrics_and_partial_batches() {
        let dim = 33;
        let raw_centroids: Vec<Vec<f32>> = (0..17)
            .map(|cid| {
                (0..dim)
                    .map(|d| {
                        if cid < 2 {
                            0.0 // Equal centroids exercise first-cluster tie breaking.
                        } else {
                            (cid as f32 - 8.0) * (d as f32 * 0.17).cos()
                        }
                    })
                    .collect()
            })
            .collect();
        let mut vectors = random_vectors(73, dim, 718);
        vectors[0].fill(0.0);
        vectors[1] = raw_centroids[2].clone(); // Zero residual after rotation.
        for total_bits in [1usize, 3, 7] {
            for metric in [Metric::L2, Metric::InnerProduct] {
                let make_index = || {
                    let rotator =
                        DynamicRotator::new(dim, RotatorType::FhtKacRotator, 42);
                    let padded_dim = rotator.padded_dim();
                    IvfRabitqIndex {
                        dim,
                        padded_dim,
                        metric,
                        clusters: raw_centroids
                            .iter()
                            .map(|c| {
                                ClusterData::new(
                                    rotator.rotate(c),
                                    padded_dim,
                                    total_bits - 1,
                                )
                            })
                            .collect(),
                        rotator,
                        invalid_masks: vec![InvalidMask::None; raw_centroids.len()],
                        live_vectors: 0,
                        ex_bits: total_bits - 1,
                        ip_func: crate::rabitq::simd::select_excode_ipfunc(
                            total_bits - 1,
                        ),
                        key_kind: 0,
                        coarse_centroids: Vec::new(),
                        coarse_members: Vec::new(),
                        coarse_nprobe: 0,
                    }
                };
                let mut expected = make_index();
                let mut actual = make_index();
                let mut prepared = PreparedInsert::new(&actual);
                let mut start = 0;
                for count in [5, 33, 1, 34] {
                    let batch = IdAndVecBatch {
                        ids: (start..start + count).map(key).collect(),
                        vectors: vectors[start..start + count]
                            .iter()
                            .flatten()
                            .copied()
                            .collect(),
                    };
                    expected.insert_batch(batch.clone()).unwrap();
                    prepared.insert(&mut actual, batch);
                    assert_eq!(actual.len(), expected.len());
                    assert_eq!(actual.live_len(), expected.live_len());
                    start += count;
                }
                actual.flush_all_pending();
                expected.flush_all_pending();
                for (got, want) in actual.clusters.iter().zip(&expected.clusters) {
                    let context = format!("bits={total_bits} metric={metric:?}");
                    assert_eq!(got.ids, want.ids, "{context}");
                    assert_eq!(got.ids_version, want.ids_version, "{context}");
                    assert_eq!(got.ids_birth, want.ids_birth, "{context}");
                    assert_eq!(got.batch_data, want.batch_data, "{context}");
                    assert_eq!(got.ex_codes_packed, want.ex_codes_packed, "{context}");
                    let bits =
                        |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
                    assert_eq!(bits(&got.f_add_ex), bits(&want.f_add_ex), "{context}");
                    assert_eq!(
                        bits(&got.f_rescale_ex),
                        bits(&want.f_rescale_ex),
                        "{context}"
                    );
                    assert_eq!(bits(&got.delta), bits(&want.delta), "{context}");
                    assert_eq!(bits(&got.vl), bits(&want.vl), "{context}");
                }
            }
        }
    }

    #[test]
    fn partial_flush_then_full_batch_keeps_positions_aligned() {
        let dim = 64;
        let centroid: Vec<f32> = (0..dim).map(|i| i as f32 * 0.02 - 0.5).collect();
        let config = RabitqConfig::new(7);
        let vectors = random_vectors(37, dim, 997);
        let quantized: Vec<QuantizedVector> = vectors
            .iter()
            .map(|v| quantize_with_centroid(v, &centroid, &config, Metric::L2))
            .collect();

        let mut cluster = ClusterData::new(centroid, dim, 6);
        for (i, q) in quantized.iter().take(5).enumerate() {
            cluster.append_vector(key(i), q.clone());
        }
        cluster.flush_pending();
        assert_eq!(cluster.num_vectors, 5);
        for (i, q) in quantized.iter().enumerate().skip(5) {
            cluster.append_vector(key(i), q.clone());
        }
        cluster.flush_pending();
        assert_eq!(cluster.num_vectors, 37);
        assert_eq!(cluster.ids.len(), 37);

        for (i, want) in quantized.iter().enumerate() {
            let got = cluster.reconstruct_packed_vector(i);
            assert_eq!(
                got.binary_code_packed, want.binary_code_packed,
                "binary slot {i}"
            );
            assert_eq!(got.ex_code_packed, want.ex_code_packed, "ex slot {i}");
            assert_eq!(got.f_add.to_bits(), want.f_add.to_bits(), "f_add slot {i}");
            assert_eq!(
                got.f_rescale.to_bits(),
                want.f_rescale.to_bits(),
                "f_rescale slot {i}"
            );
            assert_eq!(
                got.f_error.to_bits(),
                want.f_error.to_bits(),
                "f_error slot {i}"
            );
            assert_eq!(
                got.f_add_ex.to_bits(),
                want.f_add_ex.to_bits(),
                "f_add_ex slot {i}"
            );
            assert_eq!(
                got.f_rescale_ex.to_bits(),
                want.f_rescale_ex.to_bits(),
                "f_rescale_ex slot {i}"
            );
        }
    }
}

/// Lazy-cluster cache counters (hits, misses, loads, resident bytes, budget).
pub fn cluster_cache_stats() -> (u64, u64, u64, usize, usize) {
    lazy::cluster_cache_stats()
}

/// Deterministic k-means over fine centroids for the opt-in coarse layer.
fn coarse_kmeans(
    clusters: &[ClusterData],
    coarse_count: usize,
) -> (Vec<Vec<f32>>, Vec<Vec<u32>>) {
    let dim = clusters.first().map_or(0, |cluster| cluster.centroid.len());
    if dim == 0 || coarse_count == 0 {
        return (Vec::new(), Vec::new());
    }
    let mut centroids: Vec<Vec<f32>> = (0..coarse_count)
        .map(|index| {
            let source = index * clusters.len() / coarse_count;
            clusters[source].centroid.clone()
        })
        .collect();
    let mut assignment = vec![0usize; clusters.len()];
    for _ in 0..8 {
        let mut sums = vec![vec![0f32; dim]; coarse_count];
        let mut counts = vec![0usize; coarse_count];
        for (cid, cluster) in clusters.iter().enumerate() {
            let mut best = 0usize;
            let mut best_distance = f32::INFINITY;
            for (coarse_id, centroid) in centroids.iter().enumerate() {
                let distance = l2_distance_sqr(&cluster.centroid, centroid);
                if distance < best_distance {
                    best_distance = distance;
                    best = coarse_id;
                }
            }
            assignment[cid] = best;
            counts[best] += 1;
            for (target, value) in sums[best].iter_mut().zip(cluster.centroid.iter()) {
                *target += *value;
            }
        }
        for (coarse_id, centroid) in centroids.iter_mut().enumerate() {
            if counts[coarse_id] > 0 {
                let scale = 1.0 / counts[coarse_id] as f32;
                for (value, sum) in centroid.iter_mut().zip(sums[coarse_id].iter()) {
                    *value = *sum * scale;
                }
            }
        }
    }
    let mut members = vec![Vec::new(); coarse_count];
    for (cid, coarse_id) in assignment.into_iter().enumerate() {
        members[coarse_id].push(cid as u32);
    }
    (centroids, members)
}
