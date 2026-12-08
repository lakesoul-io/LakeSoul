//! ClusterData — unified memory layout for IVF clusters.
//!
//! Includes V3 persistence I/O primitives, FastScan batch layout helpers,
//! and pending-buffer incremental insert helpers.
use crate::rabitq::key::IndexKey;
use crate::rabitq::quantizer::{QuantizedParams, QuantizedVector};
use crate::rabitq::simd;
use crate::rabitq::{Metric, RabitqError};
use crc32fast::Hasher;
use std::io::{self, Read, Write};
use std::sync::Arc;

pub(crate) fn write_u32<W: Write>(
    writer: &mut W,
    value: u32,
    hasher: Option<&mut Hasher>,
) -> io::Result<()> {
    let bytes = value.to_le_bytes();
    if let Some(h) = hasher {
        h.update(&bytes);
    }
    writer.write_all(&bytes)
}

pub(crate) fn write_u64<W: Write>(
    writer: &mut W,
    value: u64,
    hasher: Option<&mut Hasher>,
) -> io::Result<()> {
    let bytes = value.to_le_bytes();
    if let Some(h) = hasher {
        h.update(&bytes);
    }
    writer.write_all(&bytes)
}

pub(crate) fn write_f32<W: Write>(
    writer: &mut W,
    value: f32,
    hasher: Option<&mut Hasher>,
) -> io::Result<()> {
    let bytes = value.to_le_bytes();
    if let Some(h) = hasher {
        h.update(&bytes);
    }
    writer.write_all(&bytes)
}

pub(crate) fn read_u8<R: Read>(
    reader: &mut R,
    hasher: Option<&mut Hasher>,
) -> io::Result<u8> {
    let mut buf = [0u8; 1];
    reader.read_exact(&mut buf)?;
    if let Some(h) = hasher {
        h.update(&buf);
    }
    Ok(buf[0])
}

pub(crate) fn read_u32<R: Read>(
    reader: &mut R,
    hasher: Option<&mut Hasher>,
) -> io::Result<u32> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf)?;
    if let Some(h) = hasher {
        h.update(&buf);
    }
    Ok(u32::from_le_bytes(buf))
}

pub(crate) fn read_u64<R: Read>(
    reader: &mut R,
    hasher: Option<&mut Hasher>,
) -> io::Result<u64> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf)?;
    if let Some(h) = hasher {
        h.update(&buf);
    }
    Ok(u64::from_le_bytes(buf))
}

pub(crate) fn read_f32<R: Read>(
    reader: &mut R,
    hasher: Option<&mut Hasher>,
) -> io::Result<f32> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf)?;
    if let Some(h) = hasher {
        h.update(&buf);
    }
    Ok(f32::from_le_bytes(buf))
}

pub(crate) fn usize_from_u64(value: u64) -> Result<usize, RabitqError> {
    usize::try_from(value)
        .map_err(|_| RabitqError::InvalidPersistence("value exceeds platform limits"))
}

pub(crate) fn metric_to_tag(metric: Metric) -> u8 {
    match metric {
        Metric::L2 => 0,
        Metric::InnerProduct => 1,
    }
}

pub(crate) fn tag_to_metric(tag: u8) -> Option<Metric> {
    match tag {
        0 => Some(Metric::L2),
        1 => Some(Metric::InnerProduct),
        _ => None,
    }
}

pub(crate) const PERSIST_MAGIC: [u8; 4] = *b"RBQ1";
pub(crate) const PERSIST_VERSION: u32 = 3; // V3: Unified memory layout with ClusterData
/// Generic 64-byte cache line aligned wrapper
/// Ensures data is aligned to cache line boundaries for optimal performance
/// Contiguous storage for packed extended codes: one allocation plus u32 offsets.
/// Replaces `Vec<Vec<u8>>`, which made one heap allocation per vector.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ExCodeStore {
    data: Vec<u8>,
    offsets: Vec<u32>,
}

impl ExCodeStore {
    pub(crate) fn with_capacity(n: usize) -> Self {
        Self { data: Vec::new(), offsets: Vec::with_capacity(n + 1) }
    }

    pub(crate) fn get_or_empty(&self, index: usize) -> &[u8] {
        if index + 1 < self.offsets.len() {
            self.get(index)
        } else {
            &[]
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn get(&self, index: usize) -> &[u8] {
        let start = self.offsets[index] as usize;
        let end = self.offsets[index + 1] as usize;
        &self.data[start..end]
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        self.data.extend_from_slice(bytes);
        self.offsets.push(self.data.len() as u32);
    }

    pub(crate) fn extend_from(&mut self, other: &Self) {
        for index in 0..other.len() {
            self.push(other.get(index));
        }
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &[u8]> {
        (0..self.len()).map(move |index| self.get(index))
    }

    pub(crate) fn into_vec(self) -> Vec<Vec<u8>> {
        (0..self.len()).map(|index| self.get(index).to_vec()).collect()
    }

    pub(crate) fn shrink_to_fit(&mut self) {
        self.data.shrink_to_fit();
        self.offsets.shrink_to_fit();
    }

    pub(crate) fn data_capacity(&self) -> usize {
        self.data.capacity() + self.offsets.capacity() * std::mem::size_of::<u32>()
    }
}

impl From<Vec<Vec<u8>>> for ExCodeStore {
    fn from(values: Vec<Vec<u8>>) -> Self {
        let mut store = Self::with_capacity(values.len());
        for value in values {
            store.push(&value);
        }
        store
    }
}

#[repr(C, align(64))]
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct AlignedVec<T> {
    data: Vec<T>,
}

impl<T> AlignedVec<T> {
    #[allow(dead_code)]
    fn new() -> Self {
        Self { data: Vec::new() }
    }

    #[allow(dead_code)]
    fn with_capacity(capacity: usize) -> Self {
        Self {
            data: Vec::with_capacity(capacity),
        }
    }
}

impl<T> std::ops::Deref for AlignedVec<T> {
    type Target = Vec<T>;
    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl<T> std::ops::DerefMut for AlignedVec<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.data
    }
}

/// Unified cluster data with contiguous memory layout
/// Eliminates V1/V2 split and scattered allocations
/// Reference: OPTIMIZATION_PLAN.md Phase 1
/// 64-byte cache line aligned for better cache efficiency
/// Packed build output buffered between vector quantisation and the FastScan
/// batch layout. Keeping binary/ex codes and scalar parameters here lets the
/// streaming builder append directly without allocating a `QuantizedVector`
/// per input row.
#[derive(Debug, Default, Clone)]
pub(crate) struct BuildPending {
    pub(crate) ids: Vec<IndexKey>,
    pub(crate) binary_codes: Vec<u8>,
    pub(crate) ex_codes: Vec<u8>,
    pub(crate) params: Vec<QuantizedParams>,
}

pub(crate) static EX_SPLIT_CLUSTERS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static EX_STORE_CLUSTERS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static EX_DOT_HITS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
pub(crate) static EX_DOT_MISSES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Where one cluster's packed ex codes live when they are not resident in L1.
#[derive(Debug, Clone)]
pub(crate) struct ExSpan {
    pub mapping: crate::rabitq::segment::SegmentMapping,
    pub body_start: u64,
    /// v1 entries carry an 8-byte length prefix; v2 entries are fixed stride.
    pub len_prefix: bool,
    pub start: usize,
    pub count: usize,
    pub base: u64,
    pub stride: u64,
    pub payload: u32,
}

#[repr(C, align(64))]
#[derive(Debug, Clone)]
pub struct ClusterData {
    /// Cluster centroid
    pub(crate) centroid: Vec<f32>,
    /// Vector IDs (all vectors in cluster)
    pub(crate) ids: Vec<IndexKey>,
    /// Segment version of each entry in `ids` (parallel array), used to
    /// prefer the newest version of a key when several segments contain it.
    pub(crate) ids_version: Vec<u32>,
    /// Catalog revision each physical record was born at. Mutation validity
    /// compares this against the key's latest mutation revision.
    pub(crate) ids_birth: Vec<u64>,
    /// Single contiguous memory block for all batches
    /// Layout: [Batch 0][Batch 1]...[Batch N]
    /// Each batch layout:
    ///   - packed_binary_codes: padded_dim * 32 / 8 bytes
    ///   - f_add: 32 * 4 bytes (f32)
    ///   - f_rescale: 32 * 4 bytes (f32)
    ///   - f_error: 32 * 4 bytes (f32)
    pub(crate) batch_data: Vec<u8>,
    /// Packed extended codes (per-vector, C++-style on-demand unpacking)
    /// Each vector: Vec<u8> containing bit-packed ex_code
    /// Memory-efficient: ~(padded_dim * ex_bits / 8) bytes per vector
    /// Unpacked on-demand only after lower-bound filtering (mimics C++ estimator.hpp:85-103)
    /// Reference: OPTIMIZATION_PLAN.md - removes 4.4x memory overhead from pre-unpacking
    pub(crate) ex_codes_packed: ExCodeStore,
    /// Non-resident ex-code locations (demand read from the L2 segment file).
    pub(crate) ex_spans: Vec<ExSpan>,
    /// Cold v2 cluster: ex codes are fetched from object storage on demand.
    pub(crate) cold_ex: Option<Arc<crate::rabitq::segment::ColdExSource>>,
    /// Per-vector ex parameters
    pub(crate) f_add_ex: Vec<f32>,
    pub(crate) f_rescale_ex: Vec<f32>,
    /// Per-vector reconstruction parameters (for fetch_embedding)
    pub(crate) delta: Vec<f32>,
    pub(crate) vl: Vec<f32>,
    /// Metadata
    pub(crate) num_vectors: usize, // vectors packed into batch_data
    pub(crate) padded_dim: usize,
    pub(crate) ex_bits: usize,
    /// Pending vectors not yet packed into batch_data (O(1) insert).
    /// Flushed in groups of 32 when full.
    pub(crate) pending_ids: Vec<IndexKey>,
    /// Version of each pending entry; pending vectors are the newest ones.
    pub(crate) pending_ids_version: Vec<u32>,
    pub(crate) pending_vectors: Vec<QuantizedVector>,
    /// Streaming-build staging buffers (binary/ex codes and scalar params).
    pub(crate) build_pending: BuildPending,
}

impl ClusterData {
    /// Whether extended codes are resident. With `LAKESOUL_VECTOR_EX_CODES=0`
    /// the loader keeps only the binary core and refinement falls back to the
    /// binary estimate.
    /// Drop spare capacity so the cache byte weight reflects live data.
    pub(crate) fn shrink_to_fit(&mut self) {
        self.centroid.shrink_to_fit();
        self.ids.shrink_to_fit();
        self.ids_version.shrink_to_fit();
        self.ids_birth.shrink_to_fit();
        self.batch_data.shrink_to_fit();
        self.ex_codes_packed.shrink_to_fit();
        self.ex_spans.shrink_to_fit();
        self.f_add_ex.shrink_to_fit();
        self.f_rescale_ex.shrink_to_fit();
        self.delta.shrink_to_fit();
        self.vl.shrink_to_fit();
    }

    pub(crate) fn has_ex_codes(&self) -> bool {
        !self.ex_codes_packed.is_empty() && self.ex_codes_packed.len() == self.ids.len()
    }

    /// Whether ex-code refinement is possible, resident or demand-read.
    pub(crate) fn has_ex_data(&self) -> bool {
        self.has_ex_codes() || !self.ex_spans.is_empty() || self.cold_ex.is_some()
    }

    /// Compute the ex-code part of the distance for one vector, reading the
    /// packed codes from the L2 segment file when they are not resident.
    pub(crate) fn ex_dot(
        &self,
        position: usize,
        query: &[f32],
        padded_dim: usize,
        ip_func: simd::ExIpFunc,
        ex_bits: usize,
    ) -> Option<f32> {
        if self.has_ex_codes() {
            EX_DOT_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Some(ip_func(
                query,
                self.ex_codes_packed.get(position),
                padded_dim,
                ex_bits,
            ));
        }
        if let Some(cold) = self.cold_ex.as_ref() {
            let mut bytes = cold.fetch(&[position]).ok()?;
            let payload = bytes.pop()?;
            EX_DOT_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Some(ip_func(query, &payload, padded_dim, ex_bits));
        }
        let span = self
            .ex_spans
            .iter()
            .find(|span| position >= span.start && position < span.start + span.count)?;
        let prefix = if span.len_prefix { 8 } else { 0 };
        let offset = span.body_start
            + span.base
            + (position - span.start) as u64 * span.stride
            + prefix;
        let end = offset.checked_add(u64::from(span.payload))?;
        let bytes = span.mapping.get(offset as usize..end as usize)?;
        EX_DOT_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(ip_func(query, bytes, padded_dim, ex_bits))
    }

    /// Approximate heap footprint of this cluster in bytes (buffer capacity
    /// plus struct overhead); used to bound process-level index caches.
    pub(crate) fn memory_bytes(&self) -> usize {
        let f32_size = std::mem::size_of::<f32>();
        let mut bytes = std::mem::size_of::<Self>();
        bytes += self.centroid.capacity() * f32_size;
        bytes += self.ids.capacity() * std::mem::size_of::<IndexKey>();
        bytes += self.ids.iter().map(|key| key.heap_bytes()).sum::<usize>();
        bytes += self.ids_version.capacity() * 4;
        bytes += self.ids_birth.capacity() * 8;
        bytes += self.batch_data.capacity();
        bytes += self.ex_codes_packed.data_capacity();
        bytes += self.f_add_ex.capacity() * f32_size;
        bytes += self.f_rescale_ex.capacity() * f32_size;
        bytes += self.delta.capacity() * f32_size;
        bytes += self.vl.capacity() * f32_size;
        bytes += self.pending_ids.capacity() * std::mem::size_of::<IndexKey>();
        bytes += self
            .pending_ids
            .iter()
            .map(|key| key.heap_bytes())
            .sum::<usize>();
        bytes += self.pending_ids_version.capacity() * 4;
        bytes += self
            .pending_vectors
            .iter()
            .map(|q| {
                std::mem::size_of::<QuantizedVector>()
                    + q.binary_code_packed.capacity()
                    + q.ex_code_packed.capacity()
            })
            .sum::<usize>();
        bytes += self.build_pending.ids.capacity() * std::mem::size_of::<IndexKey>();
        bytes += self
            .build_pending
            .ids
            .iter()
            .map(|key| key.heap_bytes())
            .sum::<usize>();
        bytes += self.build_pending.binary_codes.capacity();
        bytes += self.build_pending.ex_codes.capacity();
        bytes +=
            self.build_pending.params.capacity() * std::mem::size_of::<QuantizedParams>();
        bytes
    }

    /// Calculate bytes per batch in contiguous layout
    #[inline(always)]
    pub(crate) fn batch_stride(padded_dim: usize) -> usize {
        let binary_codes_bytes = padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        let params_bytes = std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE * 3; // f_add, f_rescale, f_error
        binary_codes_bytes + params_bytes
    }

    /// Get number of complete batches
    #[inline(always)]
    pub(crate) fn num_complete_batches(&self) -> usize {
        self.num_vectors / simd::FASTSCAN_BATCH_SIZE
    }

    /// Get number of remainder vectors
    #[inline(always)]
    pub(crate) fn num_remainder_vectors(&self) -> usize {
        self.num_vectors % simd::FASTSCAN_BATCH_SIZE
    }

    /// Zero-copy access to packed binary codes for a batch
    #[inline(always)]
    pub(crate) fn batch_bin_codes(&self, batch_idx: usize) -> &[u8] {
        let stride = Self::batch_stride(self.padded_dim);
        let offset = batch_idx * stride;
        let len = self.padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        &self.batch_data[offset..offset + len]
    }

    /// Zero-copy access to f_add parameters for a batch
    #[inline(always)]
    pub(crate) fn batch_f_add(&self, batch_idx: usize) -> &[f32] {
        let stride = Self::batch_stride(self.padded_dim);
        let offset =
            batch_idx * stride + (self.padded_dim * simd::FASTSCAN_BATCH_SIZE / 8);
        unsafe {
            std::slice::from_raw_parts(
                self.batch_data[offset..].as_ptr() as *const f32,
                simd::FASTSCAN_BATCH_SIZE,
            )
        }
    }

    /// Zero-copy access to f_rescale parameters for a batch
    #[inline(always)]
    pub(crate) fn batch_f_rescale(&self, batch_idx: usize) -> &[f32] {
        let stride = Self::batch_stride(self.padded_dim);
        let binary_bytes = self.padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        let f_add_bytes = std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        let offset = batch_idx * stride + binary_bytes + f_add_bytes;
        unsafe {
            std::slice::from_raw_parts(
                self.batch_data[offset..].as_ptr() as *const f32,
                simd::FASTSCAN_BATCH_SIZE,
            )
        }
    }

    /// Zero-copy access to f_error parameters for a batch
    #[inline(always)]
    pub(crate) fn batch_f_error(&self, batch_idx: usize) -> &[f32] {
        let stride = Self::batch_stride(self.padded_dim);
        let binary_bytes = self.padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        let f_add_bytes = std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        let f_rescale_bytes = std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        let offset = batch_idx * stride + binary_bytes + f_add_bytes + f_rescale_bytes;
        unsafe {
            std::slice::from_raw_parts(
                self.batch_data[offset..].as_ptr() as *const f32,
                simd::FASTSCAN_BATCH_SIZE,
            )
        }
    }

    /// Get f_add for a single vector (for naive search)
    #[allow(dead_code)]
    pub(crate) fn get_vector_f_add(&self, vec_idx: usize) -> f32 {
        let batch_idx = vec_idx / simd::FASTSCAN_BATCH_SIZE;
        let in_batch_idx = vec_idx % simd::FASTSCAN_BATCH_SIZE;
        self.batch_f_add(batch_idx)[in_batch_idx]
    }

    /// Get f_rescale for a single vector (for naive search)
    #[allow(dead_code)]
    pub(crate) fn get_vector_f_rescale(&self, vec_idx: usize) -> f32 {
        let batch_idx = vec_idx / simd::FASTSCAN_BATCH_SIZE;
        let in_batch_idx = vec_idx % simd::FASTSCAN_BATCH_SIZE;
        self.batch_f_rescale(batch_idx)[in_batch_idx]
    }

    /// Mutable access to batch binary codes
    #[allow(dead_code)]
    pub(crate) fn batch_bin_codes_mut(&mut self, batch_idx: usize) -> &mut [u8] {
        let stride = Self::batch_stride(self.padded_dim);
        let offset = batch_idx * stride;
        let len = self.padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        &mut self.batch_data[offset..offset + len]
    }

    /// Mutable access to f_add parameters
    #[allow(dead_code)]
    pub(crate) fn batch_f_add_mut(&mut self, batch_idx: usize) -> &mut [f32] {
        let stride = Self::batch_stride(self.padded_dim);
        let offset =
            batch_idx * stride + (self.padded_dim * simd::FASTSCAN_BATCH_SIZE / 8);
        unsafe {
            std::slice::from_raw_parts_mut(
                self.batch_data[offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            )
        }
    }

    /// Mutable access to f_rescale parameters
    #[allow(dead_code)]
    pub(crate) fn batch_f_rescale_mut(&mut self, batch_idx: usize) -> &mut [f32] {
        let stride = Self::batch_stride(self.padded_dim);
        let binary_bytes = self.padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        let f_add_bytes = std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        let offset = batch_idx * stride + binary_bytes + f_add_bytes;
        unsafe {
            std::slice::from_raw_parts_mut(
                self.batch_data[offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            )
        }
    }

    /// Mutable access to f_error parameters
    #[allow(dead_code)]
    pub(crate) fn batch_f_error_mut(&mut self, batch_idx: usize) -> &mut [f32] {
        let stride = Self::batch_stride(self.padded_dim);
        let binary_bytes = self.padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        let f_add_bytes = std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        let f_rescale_bytes = std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        let offset = batch_idx * stride + binary_bytes + f_add_bytes + f_rescale_bytes;
        unsafe {
            std::slice::from_raw_parts_mut(
                self.batch_data[offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            )
        }
    }

    /// Reconstruct a ClusterData from deserialised segment data (used during
    /// incremental flush to merge old on-disk data with new pending vectors).
    pub(crate) fn from_segment(seg: crate::rabitq::segment::ClusterSegmentData) -> Self {
        let nv = seg.ids.len();
        let version = seg.version;
        let birth = seg.birth_version;
        let mut ex_spans = Vec::new();
        if let Some(key) = seg.ex_split_key.clone() {
            if nv > 0 && seg.ex_stride > 0 && seg.ex_payload > 0 {
                if let Some(mapping) = crate::rabitq::segment::map_cached_segment(&key) {
                    let body_start = 4 + key.len() as u64;
                    if crate::rabitq::segment::validate_cached_ex(
                        &mapping,
                        body_start,
                        seg.ex_len_prefix,
                        seg.ex_base,
                        seg.ex_stride,
                        seg.ex_payload,
                    ) {
                        ex_spans.push(ExSpan {
                            mapping,
                            body_start,
                            len_prefix: seg.ex_len_prefix,
                            start: 0,
                            count: nv,
                            base: seg.ex_base,
                            stride: seg.ex_stride,
                            payload: seg.ex_payload,
                        });
                    }
                }
            }
        }
        if !ex_spans.is_empty() {
            EX_SPLIT_CLUSTERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        } else if !seg.ex_codes_packed.is_empty() {
            EX_STORE_CLUSTERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let mut cluster = Self {
            centroid: seg.centroid,
            ids: seg.ids,
            ids_version: vec![version; nv],
            ids_birth: vec![birth; nv],
            batch_data: seg.batch_data,
            ex_codes_packed: seg.ex_codes_packed,
            ex_spans,
            cold_ex: seg.cold_ex.clone(),
            f_add_ex: seg.f_add_ex,
            f_rescale_ex: seg.f_rescale_ex,
            delta: seg.delta,
            vl: seg.vl,
            num_vectors: nv,
            padded_dim: seg.padded_dim,
            ex_bits: seg.ex_bits,
            pending_ids: Vec::new(),
            pending_ids_version: Vec::new(),
            pending_vectors: Vec::new(),
            build_pending: BuildPending::default(),
        };
        cluster.shrink_to_fit();
        cluster
    }

    /// Merge segment data (base first, then deltas) into one position-aligned
    /// cluster.
    ///
    /// Each segment stores its own FastScan batches with the final batch
    /// padded to 32 vectors.  Raw `batch_data` concatenation would therefore
    /// shift every vector after a non-32-aligned segment boundary, so the
    /// merge unpacks each vector's codes/parameters and re-packs them into a
    /// single contiguous batch layout.
    pub(crate) fn merge_segments(
        segments: Vec<crate::rabitq::segment::ClusterSegmentData>,
    ) -> Result<Self, RabitqError> {
        Self::merge_segments_inner(segments, true)
    }

    /// Lazy batch tile workers already own a CPU slot in the shared pool.
    /// Repacking here stays sequential to honor their request-wide budget.
    pub(crate) fn merge_segments_sequential(
        segments: Vec<crate::rabitq::segment::ClusterSegmentData>,
    ) -> Result<Self, RabitqError> {
        Self::merge_segments_inner(segments, false)
    }

    fn merge_segments_inner(
        segments: Vec<crate::rabitq::segment::ClusterSegmentData>,
        parallel: bool,
    ) -> Result<Self, RabitqError> {
        if segments.is_empty() {
            return Err(RabitqError::InvalidPersistence(
                "cluster has no segments to merge",
            ));
        }
        if segments.len() == 1 {
            // Fresh/rebuilt cluster: nothing to merge, reuse the segment
            // layout as-is (no unpack/re-pack).
            return Ok(ClusterData::from_segment(
                segments.into_iter().next().unwrap(),
            ));
        }
        // If every segment except the last ends on a 32-vector boundary, its
        // batches need no re-packing and can be concatenated directly.
        let aligned = segments
            .iter()
            .rev()
            .skip(1)
            .all(|s| s.ids.len() % simd::FASTSCAN_BATCH_SIZE == 0);
        if aligned {
            Self::concat_aligned(segments)
        } else {
            Self::repack_segments(segments, parallel)
        }
    }

    /// Concatenate segments whose batch layouts already line up (all but the
    /// last segment end on a 32-vector boundary).
    fn concat_aligned(
        segments: Vec<crate::rabitq::segment::ClusterSegmentData>,
    ) -> Result<Self, RabitqError> {
        let mut it = segments.into_iter();
        let mut merged = ClusterData::from_segment(it.next().unwrap());
        for seg in it {
            if seg.padded_dim != merged.padded_dim || seg.ex_bits != merged.ex_bits {
                return Err(RabitqError::InvalidPersistence(
                    "segment dimension/ex_bits mismatch while merging",
                ));
            }
            merged
                .ids_version
                .extend(std::iter::repeat_n(seg.version, seg.ids.len()));
            merged
                .ids_birth
                .extend(std::iter::repeat_n(seg.birth_version, seg.ids.len()));
            let span_start = merged.ids.len();
            if let Some(key) = seg.ex_split_key.clone() {
                let count = seg.ids.len();
                if count > 0 && seg.ex_stride > 0 && seg.ex_payload > 0 {
                    if let Some(mapping) = crate::rabitq::segment::map_cached_segment(&key) {
                        let body_start = 4 + key.len() as u64;
                        if crate::rabitq::segment::validate_cached_ex(
                            &mapping,
                            body_start,
                            seg.ex_len_prefix,
                            seg.ex_base,
                            seg.ex_stride,
                            seg.ex_payload,
                        ) {
                            merged.ex_spans.push(ExSpan {
                                mapping,
                                body_start,
                                len_prefix: seg.ex_len_prefix,
                                start: span_start,
                                count,
                                base: seg.ex_base,
                                stride: seg.ex_stride,
                                payload: seg.ex_payload,
                            });
                        }
                    }
                }
            }
            merged.ids.extend(seg.ids);
            merged.batch_data.extend(seg.batch_data);
            merged.ex_codes_packed.extend_from(&seg.ex_codes_packed);
            merged.f_add_ex.extend(seg.f_add_ex);
            merged.f_rescale_ex.extend(seg.f_rescale_ex);
            merged.delta.extend(seg.delta);
            merged.vl.extend(seg.vl);
        }
        merged.num_vectors = merged.ids.len();
        Ok(merged)
    }

    /// Re-pack segments into one position-aligned batch layout.
    ///
    /// Each output batch is rebuilt independently (in parallel) from the
    /// source segments: per-vector packed binary codes and
    /// `f_add`/`f_rescale`/`f_error` parameters are extracted from the
    /// segment FastScan layouts into reusable per-thread buffers, and the
    /// per-vector metadata arrays are moved rather than cloned.
    fn repack_segments(
        segments: Vec<crate::rabitq::segment::ClusterSegmentData>,
        parallel: bool,
    ) -> Result<Self, RabitqError> {
        use rayon::prelude::*;

        let batch = simd::FASTSCAN_BATCH_SIZE;
        let n_total: usize = segments.iter().map(|s| s.ids.len()).sum();
        let centroid = segments[0].centroid.clone();
        let padded_dim = segments[0].padded_dim;
        let ex_bits = segments[0].ex_bits;
        let dim_bytes = padded_dim / 8;
        let stride = ClusterData::batch_stride(padded_dim);
        let total_batches = n_total.div_ceil(batch);
        let mut batch_data =
            crate::rabitq::memory::allocate_aligned_vec::<u8>(stride * total_batches);

        // Move the per-vector metadata out of the segments (no clones) and
        // keep the batch layouts for the parallel re-pack below.
        let mut cds: Vec<ClusterData> = Vec::with_capacity(segments.len());
        let mut offsets: Vec<usize> = Vec::with_capacity(segments.len());
        let mut ids: Vec<IndexKey> = Vec::with_capacity(n_total);
        let mut ids_version: Vec<u32> = Vec::with_capacity(n_total);
        let mut ids_birth: Vec<u64> = Vec::with_capacity(n_total);
        let mut ex_codes_packed = ExCodeStore::with_capacity(n_total);
        let mut ex_spans: Vec<ExSpan> = Vec::new();
        let mut f_add_ex: Vec<f32> = Vec::with_capacity(n_total);
        let mut f_rescale_ex: Vec<f32> = Vec::with_capacity(n_total);
        let mut delta: Vec<f32> = Vec::with_capacity(n_total);
        let mut vl: Vec<f32> = Vec::with_capacity(n_total);
        let mut start = 0usize;
        for seg in segments {
            if seg.padded_dim != padded_dim || seg.ex_bits != ex_bits {
                return Err(RabitqError::InvalidPersistence(
                    "segment dimension/ex_bits mismatch while merging",
                ));
            }
            let mut cd = ClusterData::from_segment(seg);
            ids.extend_from_slice(&cd.ids);
            ids_version.extend_from_slice(&cd.ids_version);
            ids_birth.extend_from_slice(&cd.ids_birth);
            for span in &cd.ex_spans {
                ex_spans.push(ExSpan {
                    mapping: Arc::clone(&span.mapping),
                    body_start: span.body_start,
                    len_prefix: span.len_prefix,
                    start: start + span.start,
                    count: span.count,
                    base: span.base,
                    stride: span.stride,
                    payload: span.payload,
                });
            }
            ex_codes_packed.extend_from(&cd.ex_codes_packed);
            f_add_ex.append(&mut cd.f_add_ex);
            f_rescale_ex.append(&mut cd.f_rescale_ex);
            delta.append(&mut cd.delta);
            vl.append(&mut cd.vl);
            if cd.num_vectors > 0 {
                // Keep source payloads aligned with their non-empty row ranges.
                // Empty centroid anchors must not shift the offset lookup.
                offsets.push(start);
                start += cd.num_vectors;
                cds.push(cd);
            }
        }
        let cds = &cds;
        let offsets = &offsets;

        let buffers = || {
            (
                vec![0u8; batch * dim_bytes],
                vec![0u8; padded_dim],
                vec![0f32; batch],
                vec![0f32; batch],
                vec![0f32; batch],
            )
        };
        type RepackBuffers = (Vec<u8>, Vec<u8>, Vec<f32>, Vec<f32>, Vec<f32>);
        let repack =
            |(codes, unpacked, f_add, f_rescale, f_error): &mut RepackBuffers,
             (b, batch_slice): (usize, &mut [u8])| {
                let actual = (n_total - b * batch).min(batch);
                for s in 0..actual {
                    let g = b * batch + s;
                    let idx = offsets.partition_point(|&o| o <= g) - 1;
                    let i = g - offsets[idx];
                    let cd = &cds[idx];
                    let src_batch = i / batch;
                    let src_slot = i % batch;
                    simd::unpack_fastscan_lane(
                        cd.batch_bin_codes(src_batch),
                        src_slot,
                        dim_bytes,
                        unpacked,
                    );
                    simd::pack_binary_code(
                        unpacked,
                        &mut codes[s * dim_bytes..(s + 1) * dim_bytes],
                        padded_dim,
                    );
                    f_add[s] = cd.batch_f_add(src_batch)[src_slot];
                    f_rescale[s] = cd.batch_f_rescale(src_batch)[src_slot];
                    f_error[s] = cd.batch_f_error(src_batch)[src_slot];
                }
                // The worker-local buffers are reused: clear a partial block's padding.
                codes[actual * dim_bytes..].fill(0);
                for s in actual..batch {
                    f_add[s] = 0.0;
                    f_rescale[s] = 0.0;
                    f_error[s] = 0.0;
                }

                let binary_bytes = padded_dim * batch / 8;
                simd::pack_codes(
                    codes,
                    batch,
                    dim_bytes,
                    &mut batch_slice[..binary_bytes],
                );
                let f_add_offset = binary_bytes;
                let f_rescale_offset = f_add_offset + 4 * batch;
                let f_error_offset = f_rescale_offset + 4 * batch;
                unsafe {
                    std::slice::from_raw_parts_mut(
                        batch_slice[f_add_offset..].as_mut_ptr() as *mut f32,
                        batch,
                    )
                    .copy_from_slice(f_add);
                    std::slice::from_raw_parts_mut(
                        batch_slice[f_rescale_offset..].as_mut_ptr() as *mut f32,
                        batch,
                    )
                    .copy_from_slice(f_rescale);
                    std::slice::from_raw_parts_mut(
                        batch_slice[f_error_offset..].as_mut_ptr() as *mut f32,
                        batch,
                    )
                    .copy_from_slice(f_error);
                }
            };
        if parallel {
            batch_data
                .par_chunks_mut(stride)
                .enumerate()
                .for_each_init(buffers, repack);
        } else {
            let mut scratch = buffers();
            for block in batch_data.chunks_mut(stride).enumerate() {
                repack(&mut scratch, block);
            }
        }

        Ok(ClusterData {
            centroid,
            ids_version,
            ids_birth,
            ids,
            batch_data,
            ex_codes_packed,
            ex_spans,
            cold_ex: None,
            f_add_ex,
            f_rescale_ex,
            delta,
            vl,
            num_vectors: n_total,
            padded_dim,
            ex_bits,
            pending_ids: Vec::new(),
            pending_ids_version: Vec::new(),
            pending_vectors: Vec::new(),
            build_pending: BuildPending::default(),
        })
    }

    /// Create new empty cluster
    #[allow(dead_code)]
    pub(crate) fn new(centroid: Vec<f32>, padded_dim: usize, ex_bits: usize) -> Self {
        Self {
            centroid,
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
        }
    }

    /// Calculate memory usage in bytes
    pub(crate) fn memory_usage(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.centroid.len() * 4
            + self.ids.capacity() * std::mem::size_of::<IndexKey>()
            + self.ids.iter().map(|key| key.heap_bytes()).sum::<usize>()
            + self.ids_version.capacity() * 4
            + self.ids_birth.capacity() * 8
            + self.batch_data.capacity()
            + self.ex_codes_packed.data_capacity()
            + self.f_add_ex.capacity() * 4
            + self.f_rescale_ex.capacity() * 4
            + self.delta.capacity() * 4
            + self.vl.capacity() * 4
            + self.build_pending.ids.capacity() * std::mem::size_of::<IndexKey>()
            + self.build_pending.binary_codes.capacity()
            + self.build_pending.ex_codes.capacity()
            + self.build_pending.params.capacity()
                * std::mem::size_of::<QuantizedParams>()
    }

    /// Build ClusterData from quantized vectors
    /// Implements unified memory layout with:
    /// 1. Contiguous batch storage (eliminates scattered Vec allocations)
    /// 2. Pre-unpacked ex_codes (avoids repeated unpacking)
    pub(crate) fn from_quantized_vectors(
        centroid: Vec<f32>,
        ids: Vec<IndexKey>,
        vectors: Vec<QuantizedVector>,
        padded_dim: usize,
        ex_bits: usize,
    ) -> Self {
        let num_vectors = vectors.len();
        let num_complete_batches = num_vectors / simd::FASTSCAN_BATCH_SIZE;
        let num_remainder = num_vectors % simd::FASTSCAN_BATCH_SIZE;
        let total_batches = if num_remainder > 0 {
            num_complete_batches + 1
        } else {
            num_complete_batches
        };
        // Allocate contiguous memory for all batches
        let stride = Self::batch_stride(padded_dim);
        let mut batch_data =
            crate::rabitq::memory::allocate_aligned_vec::<u8>(stride * total_batches);
        // Pre-allocate storage for packed ex_codes and parameters
        let mut ex_codes_packed = ExCodeStore::with_capacity(num_vectors);
        let mut f_add_ex = Vec::with_capacity(num_vectors);
        let mut f_rescale_ex = Vec::with_capacity(num_vectors);
        let mut delta = Vec::with_capacity(num_vectors);
        let mut vl = Vec::with_capacity(num_vectors);
        let dim_bytes = padded_dim / 8;
        // Process complete batches
        for batch_idx in 0..num_complete_batches {
            let start_idx = batch_idx * simd::FASTSCAN_BATCH_SIZE;
            let end_idx = start_idx + simd::FASTSCAN_BATCH_SIZE;
            let batch_vectors = &vectors[start_idx..end_idx];
            // Pack this batch into contiguous memory
            Self::pack_batch_into_memory(
                batch_vectors,
                &mut batch_data,
                batch_idx,
                padded_dim,
                ex_bits,
                &mut ex_codes_packed,
                &mut f_add_ex,
                &mut f_rescale_ex,
                &mut delta,
                &mut vl,
            );
        }
        // Process remainder vectors
        if num_remainder > 0 {
            let start_idx = num_complete_batches * simd::FASTSCAN_BATCH_SIZE;
            let batch_vectors = &vectors[start_idx..];
            // Pad with zeros
            let mut padded_vectors = batch_vectors.to_vec();
            let ex_bytes_per_vec = if ex_bits > 0 {
                padded_dim * ex_bits / 8
            } else {
                0
            };
            padded_vectors.resize(
                simd::FASTSCAN_BATCH_SIZE,
                QuantizedVector {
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
                },
            );
            // Call pack_batch_into_memory_partial to handle partial batches correctly
            Self::pack_batch_into_memory_partial(
                &padded_vectors,
                num_remainder, // actual number of vectors
                &mut batch_data,
                num_complete_batches,
                padded_dim,
                ex_bits,
                &mut ex_codes_packed,
                &mut f_add_ex,
                &mut f_rescale_ex,
                &mut delta,
                &mut vl,
            );
        }
        Self {
            centroid,
            ids_version: vec![0; ids.len()],
            ids_birth: vec![0; ids.len()],
            ids,
            batch_data,
            ex_codes_packed,
            ex_spans: Vec::new(),
            cold_ex: None,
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
        }
    }

    /// Pack 32 vectors into contiguous batch memory
    /// Pack a partial batch into memory (handles the last batch with < 32 vectors)
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn pack_batch_into_memory_partial(
        vectors: &[QuantizedVector],
        actual_count: usize, // actual number of vectors (before padding)
        batch_data: &mut [u8],
        batch_idx: usize,
        padded_dim: usize,
        ex_bits: usize,
        ex_codes_packed: &mut ExCodeStore,
        f_add_ex: &mut Vec<f32>,
        f_rescale_ex: &mut Vec<f32>,
        delta: &mut Vec<f32>,
        vl: &mut Vec<f32>,
    ) {
        assert_eq!(vectors.len(), simd::FASTSCAN_BATCH_SIZE);
        assert!(actual_count <= simd::FASTSCAN_BATCH_SIZE);
        let stride = Self::batch_stride(padded_dim);
        let dim_bytes = padded_dim / 8;
        // Calculate offsets in contiguous memory
        let batch_offset = batch_idx * stride;
        let binary_bytes = padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        // Collect binary codes into flat buffer (including padding)
        let mut binary_codes_flat =
            Vec::with_capacity(simd::FASTSCAN_BATCH_SIZE * dim_bytes);
        for vec in vectors.iter() {
            binary_codes_flat.extend_from_slice(&vec.binary_code_packed);
        }
        // Pack binary codes using FastScan layout
        let packed_codes = &mut batch_data[batch_offset..batch_offset + binary_bytes];
        simd::pack_codes(
            &binary_codes_flat,
            simd::FASTSCAN_BATCH_SIZE,
            dim_bytes,
            packed_codes,
        );
        // Get mutable slices for parameters
        let f_add_offset = batch_offset + binary_bytes;
        let f_rescale_offset =
            f_add_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        let f_error_offset =
            f_rescale_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        unsafe {
            let f_add_slice = std::slice::from_raw_parts_mut(
                batch_data[f_add_offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            );
            let f_rescale_slice = std::slice::from_raw_parts_mut(
                batch_data[f_rescale_offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            );
            let f_error_slice = std::slice::from_raw_parts_mut(
                batch_data[f_error_offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            );
            // Copy parameters (including padding)
            for (i, vec) in vectors.iter().enumerate() {
                f_add_slice[i] = vec.f_add;
                f_rescale_slice[i] = vec.f_rescale;
                f_error_slice[i] = vec.f_error;
            }
        }
        // Store packed ex_codes - ONLY for actual vectors, not padding!
        // C++-style: Keep codes packed, unpack on-demand during search
        for vec in vectors.iter().take(actual_count) {
            // Store packed ex_code (no unpacking!)
            if ex_bits > 0 {
                ex_codes_packed.push(&vec.ex_code_packed);
                f_add_ex.push(vec.f_add_ex);
                f_rescale_ex.push(vec.f_rescale_ex);
            } else {
                ex_codes_packed.push(&[]);
                f_add_ex.push(0.0);
                f_rescale_ex.push(0.0);
            }
            // Store reconstruction parameters
            delta.push(vec.delta);
            vl.push(vec.vl);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn pack_batch_into_memory(
        vectors: &[QuantizedVector],
        batch_data: &mut [u8],
        batch_idx: usize,
        padded_dim: usize,
        ex_bits: usize,
        ex_codes_packed: &mut ExCodeStore,
        f_add_ex: &mut Vec<f32>,
        f_rescale_ex: &mut Vec<f32>,
        delta: &mut Vec<f32>,
        vl: &mut Vec<f32>,
    ) {
        assert_eq!(vectors.len(), simd::FASTSCAN_BATCH_SIZE);
        let stride = Self::batch_stride(padded_dim);
        let dim_bytes = padded_dim / 8;
        // Calculate offsets in contiguous memory
        let batch_offset = batch_idx * stride;
        let binary_bytes = padded_dim * simd::FASTSCAN_BATCH_SIZE / 8;
        // Collect binary codes into flat buffer
        let mut binary_codes_flat =
            Vec::with_capacity(simd::FASTSCAN_BATCH_SIZE * dim_bytes);
        for vec in vectors.iter() {
            binary_codes_flat.extend_from_slice(&vec.binary_code_packed);
        }
        // Pack binary codes using FastScan layout
        let packed_codes = &mut batch_data[batch_offset..batch_offset + binary_bytes];
        simd::pack_codes(
            &binary_codes_flat,
            simd::FASTSCAN_BATCH_SIZE,
            dim_bytes,
            packed_codes,
        );
        // Get mutable slices for parameters (using pointer arithmetic like C++)
        let f_add_offset = batch_offset + binary_bytes;
        let f_rescale_offset =
            f_add_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        let f_error_offset =
            f_rescale_offset + std::mem::size_of::<f32>() * simd::FASTSCAN_BATCH_SIZE;
        unsafe {
            let f_add_slice = std::slice::from_raw_parts_mut(
                batch_data[f_add_offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            );
            let f_rescale_slice = std::slice::from_raw_parts_mut(
                batch_data[f_rescale_offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            );
            let f_error_slice = std::slice::from_raw_parts_mut(
                batch_data[f_error_offset..].as_mut_ptr() as *mut f32,
                simd::FASTSCAN_BATCH_SIZE,
            );
            // Copy parameters
            for (i, vec) in vectors.iter().enumerate() {
                f_add_slice[i] = vec.f_add;
                f_rescale_slice[i] = vec.f_rescale;
                f_error_slice[i] = vec.f_error;
            }
        }
        // Store packed ex_codes for all vectors in batch
        // C++-style: Keep codes packed, unpack on-demand during search
        for vec in vectors.iter() {
            // Store packed ex_code (no unpacking!)
            if ex_bits > 0 {
                ex_codes_packed.push(&vec.ex_code_packed);
                f_add_ex.push(vec.f_add_ex);
                f_rescale_ex.push(vec.f_rescale_ex);
            } else {
                ex_codes_packed.push(&[]);
                f_add_ex.push(0.0);
                f_rescale_ex.push(0.0);
            }
            // Store reconstruction parameters
            delta.push(vec.delta);
            vl.push(vec.vl);
        }
    }
}
// ============================================================================
// Quantized vector for temporary use during training
// ============================================================================
/// Temporary structure used during index construction
/// After construction, vectors are packed into ClusterData's unified memory layout
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct TemporaryQuantizedVector {
    binary_code_packed: Vec<u8>,
    ex_code_packed: Vec<u8>,
    f_add: f32,
    f_rescale: f32,
    f_error: f32,
    f_add_ex: f32,
    f_rescale_ex: f32,
}

/// Prototype diagnostics for the demand-read ex-code path.
pub fn ex_split_stats() -> (u64, u64, u64, u64) {
    (
        EX_SPLIT_CLUSTERS.load(std::sync::atomic::Ordering::Relaxed),
        EX_STORE_CLUSTERS.load(std::sync::atomic::Ordering::Relaxed),
        EX_DOT_HITS.load(std::sync::atomic::Ordering::Relaxed),
        EX_DOT_MISSES.load(std::sync::atomic::Ordering::Relaxed),
    )
}
