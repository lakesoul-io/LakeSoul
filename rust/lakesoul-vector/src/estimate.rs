// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

//! Vector index size and query-memory estimation.
//!
//! The retrieval path needs an estimate *before* an index exists (to choose
//! eager vs lazy loading, to admit a query against a byte budget, and to size
//! distributed build/probe tasks).  After an index exists the catalog already
//! stores exact `SegmentEntry { num_vectors, file_size }` values, so estimates
//! are only needed for the "no index yet" and "hot path pre-check" cases.
//!
//! The formula below mirrors the v1 segment layout in
//! [`crate::rabitq::segment`] and was calibrated against real cohere-10M
//! builds (dim=768, int64 primary key, nlist=256, 16 buckets):
//!
//! | total_bits | formula | measured |
//! |---:|---:|---:|
//! | 1 | 1.4726 GB | 1.4720 GB |
//! | 3 | 3.3926 GB | 3.3920 GB |
//! | 7 | 7.2326 GB | 7.2322 GB |
//!
//! Error is well below 1% for the calibrated shape; callers can pass their own
//! reserved-byte allowance when the serialized layout changes.

/// Rotation pads the dimension to a multiple of 64 (FhtKac requirement).
pub const PADDED_DIM_ALIGN: usize = 64;

/// Per-vector bytes outside the code/code-factor area:
/// `4` (id length prefix) + `16` (four f32 factors) + `22` (version/alignment/
/// segment-header amortisation, calibrated).
pub const PER_VECTOR_RESERVED_BYTES: u64 = 4 + 16 + 22;

/// Memory expansion of an eagerly loaded shard index relative to the packed
/// segment bytes on disk (calibrated: 1.47 GB packed -> ~2.18 GB RSS).
pub const EAGER_MEMORY_EXPANSION: f64 = 1.5;

/// Fraction of the eager-index budget an eager index may occupy.
///
/// The budget passed by callers already excludes the block cache, so this is
/// only a small headroom for query buffers/allocator slack.
pub const EAGER_BUDGET_FRACTION: f64 = 0.95;

/// Vectors per cluster in the v1 layout (used for amortisation only).
#[inline]
pub fn padded_dim(dim: usize) -> u64 {
    let align = PADDED_DIM_ALIGN as u64;
    ((dim as u64).div_ceil(align)) * align
}

/// Bytes of the packed RaBitQ code for one vector.
#[inline]
pub fn code_bytes(dim: usize, total_bits: u8) -> u64 {
    padded_dim(dim) / 8 * u64::from(total_bits)
}

/// Bytes per vector in a serialized segment (before centroid amortisation).
#[inline]
pub fn per_vector_bytes(dim: usize, total_bits: u8, key_bytes: usize) -> u64 {
    code_bytes(dim, total_bits) + key_bytes as u64 + PER_VECTOR_RESERVED_BYTES
}

/// Serialized bytes of one shard's index.
///
/// `n_vectors` is the shard's vector count; `nlist` is the cluster count used
/// by that shard's index.
pub fn shard_index_bytes(
    n_vectors: u64,
    dim: usize,
    total_bits: u8,
    nlist: usize,
    key_bytes: usize,
) -> u64 {
    let centroids = nlist as u64 * padded_dim(dim) * 4;
    // One segment header (21 B) + directory entry per cluster, plus per-vector
    // records. The 60 B/cluster constant covers magic/version/centroid/len
    // fields and segment padding.
    let segment_headers = nlist as u64 * 60;
    centroids
        .saturating_add(segment_headers)
        .saturating_add(n_vectors.saturating_mul(per_vector_bytes(dim, total_bits, key_bytes)))
}

/// Total index bytes across shards, including an allowance for delta
/// generations (`delta_ratio`, e.g. 0.1) that are not compacted yet.
pub fn index_bytes(shards: &[u64], delta_ratio: f64) -> u64 {
    let total: u64 = shards.iter().copied().sum();
    let ratio = if delta_ratio.is_finite() && delta_ratio >= 0.0 {
        delta_ratio
    } else {
        0.1
    };
    (total as f64 * (1.0 + ratio)).ceil() as u64
}

/// RSS needed by an eager load of `index_bytes`.
pub fn eager_memory_bytes(index_bytes: u64) -> u64 {
    (index_bytes as f64 * EAGER_MEMORY_EXPANSION).ceil() as u64
}

/// Bytes read by one lazy query: `nprobe/nlist` of each shard's blocks.
pub fn lazy_query_bytes(
    n_shards: u64,
    nprobe: usize,
    nlist: usize,
    shard_bytes: &[u64],
) -> u64 {
    if n_shards == 0 || nlist == 0 {
        return 0;
    }
    let probed = nprobe.min(nlist) as u64;
    let nlist = nlist as u64;
    // Per-shard fraction of the packed blocks, rounded up to whole clusters.
    shard_bytes
        .iter()
        .map(|bytes| bytes.saturating_mul(probed).div_ceil(nlist))
        .sum()
}

/// Selector (centroids + directory) bytes that stay resident with lazy mode.
pub fn selector_bytes(n_shards: u64, nlist: usize, dim: usize) -> u64 {
    // Centroids are padded_dim f32 values; ~64 B of directory/header per
    // cluster; plus a small per-shard header.
    let centroids = nlist as u64 * padded_dim(dim) * 4;
    let directory = nlist as u64 * 64;
    n_shards.saturating_mul(centroids + directory + 128)
}

/// Peak transient memory of a fresh build of one shard.
///
/// The builder streams the input twice and keeps one shard's packed output
/// resident for chunk flushing; the measured 16-bucket 10M builds peaked at
/// ~3.85 GB with a reader/merge base of roughly 2.5 GB, so callers should
/// treat this as a lower bound and use the returned value for scheduling.
pub fn build_peak_bytes(
    shard_vectors: u64,
    dim: usize,
    total_bits: u8,
    nlist: usize,
    key_bytes: usize,
) -> u64 {
    let packed = shard_index_bytes(shard_vectors, dim, total_bits, nlist, key_bytes);
    let reservoir = (65_536u64)
        .saturating_mul(padded_dim(dim))
        .saturating_mul(4);
    let rotation_scratch = 32_000u64
        .saturating_mul(padded_dim(dim))
        .saturating_mul(4);
    // Two streamed Arrow batches plus the packed shard buffer.
    2 * 32 * 1024 * 1024 + reservoir + rotation_scratch + packed
}

/// Query-level memory estimate for the admission check.
///
/// Eager: whole index resident (only safe when the eager budget check passed).
/// Lazy: selector plus the blocks probed by this query, multiplied by the
/// parallel probe width (bounded concurrency).
pub fn query_bytes(
    eager: bool,
    n_shards: u64,
    nprobe: usize,
    nlist: usize,
    dim: usize,
    shard_bytes: &[u64],
    parallelism: usize,
) -> u64 {
    if eager {
        let total: u64 = shard_bytes.iter().copied().sum();
        eager_memory_bytes(total)
    } else {
        let selector = selector_bytes(n_shards, nlist, dim);
        let probed = lazy_query_bytes(n_shards, nprobe, nlist, shard_bytes);
        let width = parallelism.max(1) as u64;
        selector.saturating_add(probed.saturating_mul(width))
    }
}

/// Auto lazy decision for a whole table: eager only when the projected RSS
/// fits the hot (L1) budget with headroom.
///
/// This is result-neutral: lazy and eager probe the same clusters and return
/// the same rows, so selecting lazy never changes recall or ordering.
pub fn auto_should_use_lazy(total_index_bytes: u64, hot_budget_bytes: usize) -> bool {
    if hot_budget_bytes == 0 {
        return true;
    }
    let eager = eager_memory_bytes(total_index_bytes);
    eager as f64 > hot_budget_bytes as f64 * EAGER_BUDGET_FRACTION
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Calibrated against the three real 10M builds (dim=768, int64 key,
    /// nlist=256, 16 buckets).
    #[test]
    fn formula_matches_measured_index_sizes() {
        let measured = [
            (1u8, 1_471_993_852u64),
            (3u8, 3_392_040_927u64),
            (7u8, 7_232_151_906u64),
        ];
        for (bits, real) in measured {
            let shard = shard_index_bytes(10_000_000 / 16, 768, bits, 256, 8);
            let shards = vec![shard; 16];
            let estimate = index_bytes(&shards, 0.0);
            let error = (estimate as f64 - real as f64).abs() / real as f64;
            assert!(
                error < 0.02,
                "bits={bits} estimate={estimate} real={real} error={error:.4}"
            );
        }
    }

    #[test]
    fn auto_lazy_respects_budget_and_is_result_neutral() {
        // 1.47 GB index on a 2.7 GiB budget: eager RSS ~2.2 GB > 0.9*2.7 GiB
        // (2.43 GiB)? 2.2 < 2.43 -> stays eager. Use a smaller budget to force
        // lazy.
        let bytes_1gib = 1024u64 * 1024 * 1024;
        let gib = bytes_1gib as usize;
        assert!(!auto_should_use_lazy(bytes_1gib, 4 * gib));
        assert!(auto_should_use_lazy(bytes_1gib, gib / 2));
        // A huge index never fits a modest budget, and a zero budget always
        // selects lazy (there is nothing to keep resident).
        assert!(auto_should_use_lazy(1u64 << 42, gib));
        assert!(auto_should_use_lazy(1, 0));
    }

    #[test]
    fn lazy_query_reads_fraction_and_selector_is_small() {
        let shard_bytes = [500u64 * 1024 * 1024]; // 500 MiB shard
        let whole = lazy_query_bytes(1, 256, 256, &shard_bytes);
        let eighth = lazy_query_bytes(1, 32, 256, &shard_bytes);
        assert_eq!(whole, 500 * 1024 * 1024);
        assert_eq!(eighth, 500 * 1024 * 1024 * 32 / 256);
        let selector = selector_bytes(16, 256, 768);
        // 13 MB order of magnitude, definitely not gigabytes.
        assert!(selector < 32 * 1024 * 1024);
    }

    #[test]
    fn build_peak_is_at_least_packed_shard() {
        let packed = shard_index_bytes(625_000, 768, 7, 256, 8);
        let peak = build_peak_bytes(625_000, 768, 7, 256, 8);
        assert!(peak >= packed);
        assert!(peak < packed * 4);
    }
}
