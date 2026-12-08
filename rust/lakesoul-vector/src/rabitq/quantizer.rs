use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use crate::rabitq::Metric;
use crate::rabitq::math::{dot, l2_norm_sqr, subtract, subtract_into};
use crate::rabitq::simd;

const K_TIGHT_START: [f64; 9] = [0.0, 0.15, 0.20, 0.52, 0.59, 0.71, 0.75, 0.77, 0.81];
const K_EPS: f64 = 1e-5;
const K_NENUM: f64 = 10.0;
const K_CONST_EPSILON: f32 = 1.9;

#[cfg(target_arch = "x86_64")]
#[path = "quantizer_simd.rs"]
mod x86_simd;

#[cfg(target_arch = "x86_64")]
use std::arch::is_x86_feature_detected;

/// SIMD width used by the quantiser kernels, chosen once at runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SimdLevel {
    /// Portable implementation; also the reference every other level matches.
    Scalar,
    /// AVX2 kernels (also the rollback target of the AVX-512 kill-switch).
    Avx2,
    /// AVX-512 kernels: the default whenever the CPU supports them.
    Avx512,
}

/// `LAKESOUL_VECTOR_DISABLE_AVX512=1` (or any value except `0`) disables the
/// AVX-512 kernels so an A/B run or a production rollback can force the
/// AVX2/scalar path. The variable is read once per process.
#[inline]
fn parse_disable_avx512(value: Option<&std::ffi::OsStr>) -> bool {
    match value {
        None => false,
        Some(value) => !value.is_empty() && value != "0",
    }
}

/// Runtime dispatch level for the quantiser hot path.
///
/// AVX-512 is preferred when the CPU exposes `avx512f/bw/dq/vl` and the
/// environment does not opt out; otherwise AVX2 is used, with a portable
/// scalar fallback. The decision is cached for the life of the process.
#[inline]
fn simd_level() -> SimdLevel {
    #[cfg(target_arch = "x86_64")]
    {
        static LEVEL: std::sync::OnceLock<SimdLevel> = std::sync::OnceLock::new();
        *LEVEL.get_or_init(|| {
            let disabled = parse_disable_avx512(
                std::env::var_os("LAKESOUL_VECTOR_DISABLE_AVX512").as_deref(),
            );
            if !disabled
                && is_x86_feature_detected!("avx512f")
                && is_x86_feature_detected!("avx512bw")
                && is_x86_feature_detected!("avx512dq")
                && is_x86_feature_detected!("avx512vl")
            {
                SimdLevel::Avx512
            } else if is_x86_feature_detected!("avx2") {
                SimdLevel::Avx2
            } else {
                SimdLevel::Scalar
            }
        })
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        SimdLevel::Scalar
    }
}

/// True when the running CPU (and build) can execute `level`; the parity tests
/// use it to skip levels the host cannot run.
#[cfg(test)]
fn simd_level_available(level: SimdLevel) -> bool {
    match level {
        SimdLevel::Scalar => true,
        SimdLevel::Avx2 => {
            #[cfg(target_arch = "x86_64")]
            {
                is_x86_feature_detected!("avx2")
            }
            #[cfg(not(target_arch = "x86_64"))]
            {
                false
            }
        }
        SimdLevel::Avx512 => {
            #[cfg(target_arch = "x86_64")]
            {
                is_x86_feature_detected!("avx512f")
                    && is_x86_feature_detected!("avx512bw")
                    && is_x86_feature_detected!("avx512dq")
                    && is_x86_feature_detected!("avx512vl")
            }
            #[cfg(not(target_arch = "x86_64"))]
            {
                false
            }
        }
    }
}

/// Element-wise sign/binary extraction, dispatched on `level`.
#[inline]
fn sign_binary_one_bit_into(
    residual: &[f32],
    binary: &mut [u8],
    one_bit: &mut [f32],
    level: SimdLevel,
) {
    #[cfg(target_arch = "x86_64")]
    match level {
        SimdLevel::Avx512 => {
            // SAFETY: `level` was derived from feature detection; the kernel
            // bounds every load/store by the slice lengths.
            unsafe { x86_simd::sign_binary_one_bit_avx512(residual, binary, one_bit) };
            return;
        }
        SimdLevel::Avx2 => {
            // SAFETY: as above, AVX2 was detected before this level is chosen.
            unsafe { x86_simd::sign_binary_one_bit_avx2(residual, binary, one_bit) };
            return;
        }
        SimdLevel::Scalar => {}
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = level;
    for i in 0..residual.len() {
        let bit = (residual[i] >= 0.0) as u8;
        binary[i] = bit;
        one_bit[i] = bit as f32 - 0.5;
    }
}

/// Element-wise `abs / norm`, dispatched on `level`.
#[inline]
fn normalize_abs_into(
    residual: &[f32],
    norm: f32,
    normalized_abs: &mut [f32],
    level: SimdLevel,
) {
    #[cfg(target_arch = "x86_64")]
    match level {
        SimdLevel::Avx512 => {
            // SAFETY: `level` was derived from feature detection; the kernel
            // bounds every load/store by the slice lengths.
            unsafe { x86_simd::normalize_abs_avx512(residual, norm, normalized_abs) };
            return;
        }
        SimdLevel::Avx2 => {
            // SAFETY: as above, AVX2 was detected before this level is chosen.
            unsafe { x86_simd::normalize_abs_avx2(residual, norm, normalized_abs) };
            return;
        }
        SimdLevel::Scalar => {}
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = level;
    for (dst, &value) in normalized_abs.iter_mut().zip(residual) {
        *dst = value.abs() / norm;
    }
}

/// Element-wise extended-value assembly, dispatched on `level`.
#[inline]
fn extended_values_into(
    ex_code: &[u16],
    binary: &[u8],
    ex_bits: u32,
    cb: f32,
    out: &mut [f32],
    level: SimdLevel,
) {
    #[cfg(target_arch = "x86_64")]
    match level {
        SimdLevel::Avx512 => {
            // SAFETY: `level` was derived from feature detection; the kernel
            // bounds every load/store by the slice lengths.
            unsafe {
                x86_simd::extended_values_avx512(ex_code, binary, ex_bits, cb, out)
            };
            return;
        }
        SimdLevel::Avx2 => {
            // SAFETY: as above, AVX2 was detected before this level is chosen.
            unsafe { x86_simd::extended_values_avx2(ex_code, binary, ex_bits, cb, out) };
            return;
        }
        SimdLevel::Scalar => {}
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = level;
    for i in 0..out.len() {
        let total_code = ex_code[i] as u32 + ((binary[i] as u32) << ex_bits);
        out[i] = total_code as f32 + cb;
    }
}

/// `ipnorm` reduction of `quantize_ex_with_inv_into`, dispatched on `level`.
#[inline]
fn quantize_ex_reduction(
    o_abs: &[f32],
    residual: &[f32],
    t: f64,
    max_val: i32,
    code: &mut [u16],
    level: SimdLevel,
) -> f64 {
    #[cfg(target_arch = "x86_64")]
    match level {
        SimdLevel::Avx512 => {
            // SAFETY: `level` was derived from feature detection; the kernel
            // bounds every load/store by the slice lengths.
            return unsafe {
                x86_simd::quantize_ex_avx512(o_abs, residual, t, max_val, code)
            };
        }
        SimdLevel::Avx2 => {
            // SAFETY: as above, AVX2 was detected before this level is chosen.
            return unsafe {
                x86_simd::quantize_ex_avx2(o_abs, residual, t, max_val, code)
            };
        }
        SimdLevel::Scalar => {}
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = level;
    let mut ipnorm = 0.0f64;
    for i in 0..o_abs.len() {
        let mut cur = (t * o_abs[i] as f64 + K_EPS) as i32;
        if cur > max_val {
            cur = max_val;
        }
        code[i] = cur as u16;
        ipnorm += (cur as f64 + 0.5) * o_abs[i] as f64;
    }
    if max_val > 0 {
        let mask = max_val as u16;
        for (idx, &res) in residual.iter().enumerate().take(o_abs.len()) {
            if res < 0.0 {
                code[idx] = (!code[idx]) & mask;
            }
        }
    }
    ipnorm
}

/// Configuration for RaBitQ quantisation.
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct RabitqConfig {
    pub total_bits: usize,
    /// Precomputed constant scaling factor for faster quantization.
    /// If None, compute optimal t for each vector (slower but more accurate).
    /// If Some(t_const), use this constant for all vectors (100-500x faster).
    pub t_const: Option<f32>,
}

impl RabitqConfig {
    pub fn new(total_bits: usize) -> Self {
        RabitqConfig {
            total_bits,
            t_const: None, // Default to precise mode
        }
    }

    /// Create a faster config with precomputed scaling factor.
    /// This trades <1% accuracy for 100-500x faster quantization.
    pub fn faster(dim: usize, total_bits: usize, seed: u64) -> Self {
        let ex_bits = total_bits.saturating_sub(1);
        let t_const = if ex_bits > 0 {
            Some(compute_const_scaling_factor(dim, ex_bits, seed))
        } else {
            None
        };

        RabitqConfig {
            total_bits,
            t_const,
        }
    }
}

impl Default for RabitqConfig {
    fn default() -> Self {
        Self::new(7) // Default to 7 bits as per MSTG spec
    }
}

/// Quantised representation of a vector using packed format (aligned with C++ implementation).
///
/// Binary codes and extended codes are stored in bit-packed format for memory efficiency.
/// - `binary_code_packed`: 1 bit per dimension
/// - `ex_code_packed`: ex_bits per dimension
///
/// For performance-critical search operations, unpacked codes are cached to avoid
/// repeated unpacking overhead.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct QuantizedVector {
    /// Packed binary code (1 bit per element)
    pub binary_code_packed: Vec<u8>,
    /// Packed extended code (ex_bits per element)
    pub ex_code_packed: Vec<u8>,
    /// Number of extended bits per element
    pub ex_bits: u8,
    /// Original dimension (before padding)
    pub dim: usize,
    pub delta: f32,
    pub vl: f32,
    pub f_add: f32,
    pub f_rescale: f32,
    pub f_error: f32,
    pub residual_norm: f32,
    pub f_add_ex: f32,
    pub f_rescale_ex: f32,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct QuantizedParams {
    pub f_add: f32,
    pub f_rescale: f32,
    pub f_error: f32,
    pub delta: f32,
    pub vl: f32,
    pub f_add_ex: f32,
    pub f_rescale_ex: f32,
}

/// 每个量化 worker 复用的输出和中间缓冲区。
///
/// 这些缓冲区只随单个向量维度和有限位宽的 rescale 事件数增长，
/// 不随数据集规模增长；它们在 worker 生命周期内复用，避免逐向量分配。
pub(crate) struct QuantizeScratch {
    pub packed_binary: Vec<u8>,
    pub packed_ex: Vec<u8>,
    residual: Vec<f32>,
    binary: Vec<u8>,
    normalized_abs: Vec<f32>,
    ex_code: Vec<u16>,
    rescale_levels: Vec<i32>,
    rescale_events: Vec<u64>,
    rescale_sorted: Vec<u64>,
    one_bit_values: Vec<f32>,
    extended_values: Vec<f32>,
}

impl QuantizeScratch {
    pub(crate) fn new(dim: usize) -> Self {
        Self {
            packed_binary: Vec::with_capacity(dim.div_ceil(8)),
            packed_ex: Vec::new(),
            residual: Vec::new(),
            binary: Vec::new(),
            normalized_abs: Vec::new(),
            ex_code: Vec::new(),
            rescale_levels: Vec::new(),
            rescale_events: Vec::new(),
            rescale_sorted: Vec::new(),
            one_bit_values: Vec::new(),
            extended_values: Vec::new(),
        }
    }
}

/// 量化热路径的无分配实现。
///
/// 与 `quantize_with_centroid` 使用相同的计算顺序和打包格式，但把
/// 中间向量、rescale 事件数组以及最终 packed 输出全部放进 worker scratch，
/// 避免每个输入向量反复申请多个 Vec 并再复制一次输出。
pub(crate) fn quantize_with_centroid_parts_into(
    data: &[f32],
    centroid: &[f32],
    config: &RabitqConfig,
    metric: Metric,
    scratch: &mut QuantizeScratch,
) -> QuantizedParams {
    quantize_with_centroid_parts_into_with_level(
        data,
        centroid,
        config,
        metric,
        scratch,
        simd_level(),
    )
}

/// [`quantize_with_centroid_parts_into`] with an explicit SIMD level.
///
/// Keeping the level as a parameter lets the parity tests drive the scalar,
/// AVX2 and AVX-512 paths through the exact same control flow. Every level must
/// produce identical packed bytes and returned factors.
pub(crate) fn quantize_with_centroid_parts_into_with_level(
    data: &[f32],
    centroid: &[f32],
    config: &RabitqConfig,
    metric: Metric,
    scratch: &mut QuantizeScratch,
    level: SimdLevel,
) -> QuantizedParams {
    assert_eq!(data.len(), centroid.len());
    assert!((1..=9).contains(&config.total_bits));
    let dim = data.len();
    let ex_bits = config.total_bits.saturating_sub(1);

    scratch.residual.resize(dim, 0.0);
    subtract_into(data, centroid, &mut scratch.residual);
    scratch.binary.resize(dim, 0);
    scratch.one_bit_values.resize(dim, 0.0);
    sign_binary_one_bit_into(
        &scratch.residual,
        &mut scratch.binary,
        &mut scratch.one_bit_values,
        level,
    );

    let (ipnorm_inv, norm_residual_sqr) = if ex_bits > 0 {
        scratch.normalized_abs.resize(dim, 0.0);
        let norm_sqr = scratch
            .residual
            .iter()
            .map(|value| value.abs() * value.abs())
            .sum::<f32>();
        let norm = norm_sqr.sqrt();
        let norm_residual_sqr = l2_norm_sqr(&scratch.residual);
        if norm <= f32::EPSILON {
            scratch.ex_code.resize(dim, 0);
            // resize does not initialize entries that are already present.
            // A reused worker must not carry a previous vector's codes into
            // a zero-residual vector (e.g. a singleton GIST cluster).
            scratch.ex_code.fill(0);
            (1.0, norm_residual_sqr)
        } else {
            normalize_abs_into(
                &scratch.residual,
                norm,
                &mut scratch.normalized_abs,
                level,
            );
            let t = config.t_const.unwrap_or_else(|| {
                best_rescale_factor_into(
                    &scratch.normalized_abs,
                    ex_bits,
                    &mut scratch.rescale_levels,
                    &mut scratch.rescale_events,
                    &mut scratch.rescale_sorted,
                    level,
                ) as f32
            });
            let ipnorm_inv = quantize_ex_with_inv_into(
                &scratch.normalized_abs,
                &scratch.residual,
                ex_bits,
                t as f64,
                &mut scratch.ex_code,
                level,
            );
            (ipnorm_inv, norm_residual_sqr)
        }
    } else {
        scratch.ex_code.clear();
        (1.0, l2_norm_sqr(&scratch.residual))
    };

    let cb = -((1 << ex_bits) as f32 - 0.5);
    scratch.extended_values.resize(dim, 0.0);
    if ex_bits == 0 {
        // No extended code exists, so `total_code` is the binary bit and the
        // assembly is exactly the already-computed +-0.5 one-bit vector.
        scratch
            .extended_values
            .copy_from_slice(&scratch.one_bit_values);
    } else {
        extended_values_into(
            &scratch.ex_code,
            &scratch.binary,
            ex_bits as u32,
            cb,
            &mut scratch.extended_values,
            level,
        );
    }

    let norm_quan_sqr = l2_norm_sqr(&scratch.extended_values);
    let dot_residual_quant = dot(&scratch.residual, &scratch.extended_values);
    let norm_residual = norm_residual_sqr.sqrt();
    let norm_quant = norm_quan_sqr.sqrt();
    let denom = (norm_residual * norm_quant).max(f32::EPSILON);
    let cos_similarity = (dot_residual_quant / denom).clamp(-1.0, 1.0);
    let delta = if norm_quant <= f32::EPSILON {
        0.0
    } else {
        (norm_residual / norm_quant) * cos_similarity
    };
    let vl = delta * cb;

    // 两套因子共享 residual 范数和 residual·centroid，避免对同一向量
    // 重复执行多次完整 dot/l2 扫描。
    let one_bit_norm_sqr = l2_norm_sqr(&scratch.one_bit_values);
    let dot_residual_centroid = if metric == Metric::InnerProduct {
        dot(&scratch.residual, centroid)
    } else {
        0.0
    };
    let (f_add, f_rescale, f_error, _residual_norm) = compute_one_bit_factors_precomputed(
        &scratch.residual,
        centroid,
        &scratch.one_bit_values,
        norm_residual_sqr,
        one_bit_norm_sqr,
        dot_residual_centroid,
        metric,
    );
    let (f_add_ex, f_rescale_ex) = if ex_bits > 0 {
        compute_extended_factors_precomputed(
            &scratch.residual,
            centroid,
            &scratch.extended_values,
            norm_residual_sqr,
            dot_residual_centroid,
            ipnorm_inv,
            metric,
        )
    } else {
        (0.0, 0.0)
    };

    scratch.packed_binary.resize(dim.div_ceil(8), 0);
    simd::pack_binary_code(&scratch.binary, &mut scratch.packed_binary, dim);

    let ex_code_packed_size = match ex_bits {
        0 => dim / 16 * 2,
        1 => dim / 16 * 2,
        2 => dim / 16 * 4,
        6 => dim / 16 * 12,
        _ => (dim * ex_bits).div_ceil(8),
    };
    scratch.packed_ex.resize(ex_code_packed_size, 0);
    match ex_bits {
        0 => {}
        1 => simd::pack_ex_code_1bit_cpp_compat(
            &scratch.ex_code,
            &mut scratch.packed_ex,
            dim,
        ),
        2 => simd::pack_ex_code_2bit_cpp_compat(
            &scratch.ex_code,
            &mut scratch.packed_ex,
            dim,
        ),
        6 => simd::pack_ex_code_6bit_cpp_compat(
            &scratch.ex_code,
            &mut scratch.packed_ex,
            dim,
        ),
        _ => simd::pack_ex_code(
            &scratch.ex_code,
            &mut scratch.packed_ex,
            dim,
            ex_bits as u8,
        ),
    }

    QuantizedParams {
        f_add,
        f_rescale,
        f_error,
        delta,
        vl,
        f_add_ex,
        f_rescale_ex,
    }
}

impl QuantizedVector {
    /// Unpack binary code for computation
    #[inline]
    pub fn unpack_binary_code(&self) -> Vec<u8> {
        let mut binary_code = vec![0u8; self.dim];
        simd::unpack_binary_code(&self.binary_code_packed, &mut binary_code, self.dim);
        binary_code
    }

    /// Unpack extended code for computation
    #[inline]
    pub fn unpack_ex_code(&self) -> Vec<u16> {
        let mut ex_code = vec![0u16; self.dim];
        simd::unpack_ex_code(&self.ex_code_packed, &mut ex_code, self.dim, self.ex_bits);
        ex_code
    }

    /// Ensure unpacked caches are populated (No-op in memory-optimized version)
    pub fn ensure_unpacked_cache(&mut self) {}

    /// Calculate heap memory usage in bytes
    pub fn heap_size(&self) -> usize {
        self.binary_code_packed.capacity() * std::mem::size_of::<u8>()
            + self.ex_code_packed.capacity() * std::mem::size_of::<u8>()
    }
}

/// Quantise a vector relative to a centroid with custom configuration.
pub fn quantize_with_centroid(
    data: &[f32],
    centroid: &[f32],
    config: &RabitqConfig,
    metric: Metric,
) -> QuantizedVector {
    quantize_with_centroid_with_level(data, centroid, config, metric, simd_level())
}

/// [`quantize_with_centroid`] with an explicit SIMD level; the parity tests use
/// it to compare the scalar, AVX2 and AVX-512 paths.
pub(crate) fn quantize_with_centroid_with_level(
    data: &[f32],
    centroid: &[f32],
    config: &RabitqConfig,
    metric: Metric,
    level: SimdLevel,
) -> QuantizedVector {
    assert_eq!(data.len(), centroid.len());
    assert!((1..=16).contains(&config.total_bits));
    let dim = data.len();
    let ex_bits = config.total_bits.saturating_sub(1);

    let residual = subtract(data, centroid);
    let mut binary_code = vec![0u8; dim];
    for (idx, &value) in residual.iter().enumerate() {
        if value >= 0.0 {
            binary_code[idx] = 1u8;
        }
    }

    let (ex_code, ipnorm_inv) = if ex_bits > 0 {
        ex_bits_code_with_inv(&residual, ex_bits, config.t_const, level)
    } else {
        (vec![0u16; dim], 1.0f32)
    };

    let mut total_code = vec![0u16; dim];
    for i in 0..dim {
        total_code[i] = ex_code[i] + ((binary_code[i] as u16) << ex_bits);
    }

    let (f_add, f_rescale, f_error, residual_norm) =
        compute_one_bit_factors(&residual, centroid, &binary_code, metric);
    let cb = -((1 << ex_bits) as f32 - 0.5);
    let quantized_shifted: Vec<f32> =
        total_code.iter().map(|&code| code as f32 + cb).collect();
    let norm_quan_sqr = l2_norm_sqr(&quantized_shifted);
    let dot_residual_quant = dot(&residual, &quantized_shifted);

    let norm_residual_sqr = l2_norm_sqr(&residual);
    let norm_residual = norm_residual_sqr.sqrt();
    let norm_quant = norm_quan_sqr.sqrt();
    let denom = (norm_residual * norm_quant).max(f32::EPSILON);
    let cos_similarity = (dot_residual_quant / denom).clamp(-1.0, 1.0);
    let delta = if norm_quant <= f32::EPSILON {
        0.0
    } else {
        (norm_residual / norm_quant) * cos_similarity
    };
    let vl = delta * cb;

    let mut f_add_ex = 0.0f32;
    let mut f_rescale_ex = 0.0f32;
    if ex_bits > 0 {
        let factors = compute_extended_factors(
            &residual,
            centroid,
            &binary_code,
            &ex_code,
            ipnorm_inv,
            metric,
            ex_bits,
        );
        f_add_ex = factors.0;
        f_rescale_ex = factors.1;
    }

    // Pack binary code and ex code into bit-packed format
    let binary_code_packed_size = dim.div_ceil(8);
    let mut binary_code_packed = vec![0u8; binary_code_packed_size];
    simd::pack_binary_code(&binary_code, &mut binary_code_packed, dim);

    // Use C++-compatible packing format for ex_code (Phase 4 optimization)
    // This enables direct SIMD operations without unpacking overhead
    let ex_code_packed_size = match ex_bits {
        0 => dim / 16 * 2, // 1-bit total (binary only), but allocate for consistency
        1 => dim / 16 * 2, // 2-bit total (1-bit ex-code) - not commonly used
        2 => dim / 16 * 4, // 3-bit total (2-bit ex-code)
        6 => dim / 16 * 12, // 7-bit total (6-bit ex-code)
        _ => (dim * ex_bits).div_ceil(8), // Fallback for other bit configs
    };
    let mut ex_code_packed = vec![0u8; ex_code_packed_size];

    // Pack using C++-compatible format based on ex_bits
    match ex_bits {
        0 => {
            // Binary-only: no ex-code to pack (all zeros)
            // Keep packed array as zeros
        }
        1 => {
            // 1-bit ex-code (2-bit total RaBitQ)
            simd::pack_ex_code_1bit_cpp_compat(&ex_code, &mut ex_code_packed, dim);
        }
        2 => {
            // 2-bit ex-code (3-bit total RaBitQ)
            simd::pack_ex_code_2bit_cpp_compat(&ex_code, &mut ex_code_packed, dim);
        }
        6 => {
            // 6-bit ex-code (7-bit total RaBitQ)
            simd::pack_ex_code_6bit_cpp_compat(&ex_code, &mut ex_code_packed, dim);
        }
        _ => {
            // Fallback to generic packing for unsupported bit configs
            simd::pack_ex_code(&ex_code, &mut ex_code_packed, dim, ex_bits as u8);
        }
    }

    QuantizedVector {
        binary_code_packed,
        ex_code_packed,
        ex_bits: ex_bits as u8,
        dim,
        delta,
        vl,
        f_add,
        f_rescale,
        f_error,
        residual_norm,
        f_add_ex,
        f_rescale_ex,
    }
}

fn compute_one_bit_factors(
    residual: &[f32],
    centroid: &[f32],
    binary_code: &[u8],
    metric: Metric,
) -> (f32, f32, f32, f32) {
    let dim = residual.len();
    let xu_cb: Vec<f32> = binary_code.iter().map(|&bit| bit as f32 - 0.5f32).collect();
    let l2_sqr = l2_norm_sqr(residual);
    let l2_norm = l2_sqr.sqrt();
    let xu_cb_norm_sqr = l2_norm_sqr(&xu_cb);
    let ip_resi_xucb = dot(residual, &xu_cb);
    let ip_cent_xucb = dot(centroid, &xu_cb);
    let dot_residual_centroid = dot(residual, centroid);

    let mut denom = ip_resi_xucb;
    if denom.abs() <= f32::EPSILON {
        denom = f32::INFINITY;
    }

    let mut tmp_error = 0.0f32;
    if dim > 1 {
        let ratio = ((l2_sqr * xu_cb_norm_sqr) / (denom * denom)) - 1.0;
        if ratio.is_finite() && ratio > 0.0 {
            tmp_error = l2_norm
                * K_CONST_EPSILON
                * ((ratio / ((dim - 1) as f32)).max(0.0)).sqrt();
        }
    }

    let (f_add, f_rescale, f_error) = match metric {
        Metric::L2 => {
            let f_add = l2_sqr + 2.0 * l2_sqr * ip_cent_xucb / denom;
            let f_rescale = -2.0 * l2_sqr / denom;
            let f_error = 2.0 * tmp_error;
            (f_add, f_rescale, f_error)
        }
        Metric::InnerProduct => {
            let f_add = 1.0 - dot_residual_centroid + l2_sqr * ip_cent_xucb / denom;
            let f_rescale = -l2_sqr / denom;
            let f_error = tmp_error;
            (f_add, f_rescale, f_error)
        }
    };

    (f_add, f_rescale, f_error, l2_norm)
}

fn compute_one_bit_factors_precomputed(
    residual: &[f32],
    centroid: &[f32],
    xu_cb: &[f32],
    l2_sqr: f32,
    xu_cb_norm_sqr: f32,
    dot_residual_centroid: f32,
    metric: Metric,
) -> (f32, f32, f32, f32) {
    let dim = residual.len();
    let l2_norm = l2_sqr.sqrt();
    let ip_resi_xucb = dot(residual, xu_cb);
    let ip_cent_xucb = dot(centroid, xu_cb);
    let mut denom = ip_resi_xucb;
    if denom.abs() <= f32::EPSILON {
        denom = f32::INFINITY;
    }

    let mut tmp_error = 0.0f32;
    if dim > 1 {
        let ratio = ((l2_sqr * xu_cb_norm_sqr) / (denom * denom)) - 1.0;
        if ratio.is_finite() && ratio > 0.0 {
            tmp_error = l2_norm
                * K_CONST_EPSILON
                * ((ratio / ((dim - 1) as f32)).max(0.0)).sqrt();
        }
    }

    let (f_add, f_rescale, f_error) = match metric {
        Metric::L2 => (
            l2_sqr + 2.0 * l2_sqr * ip_cent_xucb / denom,
            -2.0 * l2_sqr / denom,
            2.0 * tmp_error,
        ),
        Metric::InnerProduct => (
            1.0 - dot_residual_centroid + l2_sqr * ip_cent_xucb / denom,
            -l2_sqr / denom,
            tmp_error,
        ),
    };
    (f_add, f_rescale, f_error, l2_norm)
}

fn ex_bits_code_with_inv(
    residual: &[f32],
    ex_bits: usize,
    t_const: Option<f32>,
    level: SimdLevel,
) -> (Vec<u16>, f32) {
    let dim = residual.len();
    let mut normalized_abs: Vec<f32> = residual.iter().map(|x| x.abs()).collect();
    let norm = normalized_abs.iter().map(|x| x * x).sum::<f32>().sqrt();

    if norm <= f32::EPSILON {
        return (vec![0u16; dim], 1.0);
    }

    for value in normalized_abs.iter_mut() {
        *value /= norm;
    }

    // Use precomputed t_const if available, otherwise compute optimal t
    let t = if let Some(t) = t_const {
        t as f64
    } else {
        best_rescale_factor(&normalized_abs, ex_bits, level)
    };

    quantize_ex_with_inv(&normalized_abs, residual, ex_bits, t, level)
}

fn best_rescale_factor_heap(o_abs: &[f32], ex_bits: usize) -> f64 {
    let dim = o_abs.len();
    let max_o = o_abs.iter().cloned().fold(0.0f32, f32::max) as f64;
    if max_o <= f64::EPSILON {
        return 1.0;
    }

    let table_idx = ex_bits.min(K_TIGHT_START.len() - 1);
    let t_end = (((1 << ex_bits) - 1) as f64 + K_NENUM) / max_o;
    let t_start = t_end * K_TIGHT_START[table_idx];

    let mut cur_o_bar = vec![0i32; dim];
    let mut sqr_denominator = dim as f64 * 0.25;
    let mut numerator = 0.0f64;

    for (idx, &val) in o_abs.iter().enumerate() {
        let cur = ((t_start * val as f64) + K_EPS) as i32;
        cur_o_bar[idx] = cur;
        sqr_denominator += (cur * cur + cur) as f64;
        numerator += (cur as f64 + 0.5) * val as f64;
    }

    #[derive(Copy, Clone, Debug)]
    struct HeapEntry {
        t: f64,
        idx: usize,
    }

    impl PartialEq for HeapEntry {
        fn eq(&self, other: &Self) -> bool {
            self.t.to_bits() == other.t.to_bits() && self.idx == other.idx
        }
    }

    impl Eq for HeapEntry {}

    impl PartialOrd for HeapEntry {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for HeapEntry {
        fn cmp(&self, other: &Self) -> Ordering {
            self.t
                .total_cmp(&other.t)
                .then_with(|| self.idx.cmp(&other.idx))
        }
    }

    let mut heap: BinaryHeap<Reverse<HeapEntry>> = BinaryHeap::new();
    for (idx, &val) in o_abs.iter().enumerate() {
        if val > 0.0 {
            let next_t = (cur_o_bar[idx] + 1) as f64 / val as f64;
            heap.push(Reverse(HeapEntry { t: next_t, idx }));
        }
    }

    let mut max_ip = 0.0f64;
    let mut best_t = t_start;

    while let Some(Reverse(HeapEntry { t: cur_t, idx })) = heap.pop() {
        if cur_t >= t_end {
            continue;
        }

        cur_o_bar[idx] += 1;
        let update = cur_o_bar[idx];
        sqr_denominator += 2.0 * update as f64;
        numerator += o_abs[idx] as f64;

        let cur_ip = numerator / sqr_denominator.sqrt();
        if cur_ip > max_ip {
            max_ip = cur_ip;
            best_t = cur_t;
        }

        if update < (1 << ex_bits) - 1 && o_abs[idx] > 0.0 {
            let t_next = (update + 1) as f64 / o_abs[idx] as f64;
            if t_next < t_end {
                heap.push(Reverse(HeapEntry { t: t_next, idx }));
            }
        }
    }

    if best_t <= 0.0 {
        t_start.max(f64::EPSILON)
    } else {
        best_t
    }
}

#[inline]
fn rescale_event_key(level: i32, value: f64, reciprocal: f64, payload_mask: u64) -> u64 {
    let approximate = (level as f64 * reciprocal).to_bits();
    if (approximate.wrapping_add(4) & payload_mask) < 8 {
        (level as f64 / value).to_bits()
    } else {
        approximate
    }
}

/// 给定一组绝对值 o_abs 和量化位宽 ex_bits，搜索一个最优缩放因子 t，
/// 使得量化后的整数表示与原始绝对值向量的“余弦相似度”最大。
/// 函数最终返回这个缩放因子 t。
///
/// # 参数
/// * o_abs 绝对值
/// * ex_bits 量化位宽
///
/// # 返回值
/// # t 缩放因子
fn best_rescale_factor(o_abs: &[f32], ex_bits: usize, level: SimdLevel) -> f64 {
    let mut levels = Vec::new();
    let mut events = Vec::new();
    let mut sorted = Vec::new();
    best_rescale_factor_into(o_abs, ex_bits, &mut levels, &mut events, &mut sorted, level)
}

/// Sort the packed event keys produced by [`best_rescale_factor_into`].
///
/// `events.sort_unstable()` is the reference. The keys are unique by
/// construction (`payload = index << 9 | level`), so their relative order is
/// fully determined by their `u64` values and any correct sort yields the same
/// sequence. Comparison-sorting ~1k random `u64`s spends its time on branch
/// misses, while a counting sort is cheap: the quantiser's keys are the bit
/// patterns of positive `f64`s whose event times all fall inside
/// `[t_start, t_end]`, so the keys share a long high-bit prefix and their
/// varying bits are concentrated at the top of that variation range. Bucketing
/// on the highest varying 11 bits therefore gives short, evenly spread buckets
/// that an insertion sort can finish. Inputs that do not fit that shape (small
/// arrays, or a span too wide for one bucket digit) fall back to
/// `sort_unstable`, which keeps the function exact for every input.
fn sort_rescale_events(events: &mut Vec<u64>, sorted: &mut Vec<u64>) {
    const MIN_BUCKETED: usize = 256;
    const BITS: u32 = 11;
    const BUCKETS: usize = 1 << BITS;
    let n = events.len();
    if n < MIN_BUCKETED {
        events.sort_unstable();
        return;
    }
    let mut min_key = u64::MAX;
    let mut max_key = 0u64;
    for &key in events.iter() {
        min_key = min_key.min(key);
        max_key = max_key.max(key);
    }
    // Number of leading bits shared by every key (the min/max range brackets
    // the whole array). Bucketing starts right below the common prefix.
    let common = (min_key ^ max_key).leading_zeros();
    let shift = (u64::BITS - common).saturating_sub(BITS);
    let base = min_key >> shift;
    let mut counts = [0u32; BUCKETS];
    let mut keys_fit = true;
    for &key in events.iter() {
        let bucket = (key >> shift).wrapping_sub(base) as usize;
        if bucket >= BUCKETS {
            keys_fit = false;
            break;
        }
        counts[bucket] += 1;
    }
    if !keys_fit {
        events.sort_unstable();
        return;
    }
    let mut starts = [0u32; BUCKETS];
    let mut sum = 0u32;
    for (start, &count) in starts.iter_mut().zip(counts.iter()) {
        *start = sum;
        sum += count;
    }
    // `counts` becomes the scatter cursor and ends at each bucket's exclusive
    // end, which is exactly the range to sort below.
    counts.copy_from_slice(&starts);
    sorted.clear();
    sorted.resize(n, 0);
    for &key in events.iter() {
        let bucket = (key >> shift).wrapping_sub(base) as usize;
        sorted[counts[bucket] as usize] = key;
        counts[bucket] += 1;
    }
    const INSERTION_LIMIT: usize = 32;
    for (&start, &end) in starts.iter().zip(counts.iter()) {
        let (start, end) = (start as usize, end as usize);
        match end - start {
            0 | 1 => {}
            2..=INSERTION_LIMIT => insertion_sort_keys(&mut sorted[start..end]),
            _ => sorted[start..end].sort_unstable(),
        }
    }
    events.clear();
    events.extend_from_slice(sorted);
}

/// Insertion sort used for the short per-bucket runs of
/// [`sort_rescale_events`]; ascending order, identical to comparison sort.
fn insertion_sort_keys(keys: &mut [u64]) {
    for i in 1..keys.len() {
        let value = keys[i];
        let mut j = i;
        while j > 0 && keys[j - 1] > value {
            keys[j] = keys[j - 1];
            j -= 1;
        }
        keys[j] = value;
    }
}

/// Second pass of [`best_rescale_factor_into`]: turn the packed `cur/end`
/// scratch slots into the event keys, dispatched on `level`. The caller has
/// reserved the exact capacity and cleared `events`.
fn generate_rescale_events(
    o_abs: &[f32],
    levels: &[i32],
    payload_mask: u64,
    time_mask: u64,
    events: &mut Vec<u64>,
    level: SimdLevel,
) {
    // The AVX2 key test compares the masked low bits with a signed 64-bit
    // comparison; that is only equivalent to the scalar unsigned test while the
    // payload fits below the sign bit. Fall back for absurdly wide payloads.
    let payload_bits = u64::BITS - payload_mask.leading_zeros();
    #[cfg(target_arch = "x86_64")]
    if payload_bits < 62 {
        match level {
            SimdLevel::Avx512 => {
                // SAFETY: `level` was derived from feature detection; the
                // kernels only write inside the reserved `events` capacity.
                unsafe {
                    x86_simd::rescale_events_avx512(
                        o_abs,
                        levels,
                        payload_mask,
                        time_mask,
                        events,
                    )
                };
                return;
            }
            SimdLevel::Avx2 => {
                // SAFETY: as above, AVX2 was detected before this level is chosen.
                unsafe {
                    x86_simd::rescale_events_avx2(
                        o_abs,
                        levels,
                        payload_mask,
                        time_mask,
                        events,
                    )
                };
                return;
            }
            SimdLevel::Scalar => {}
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = (level, payload_bits);
    const LEVEL_BITS: u32 = 9;
    const LEVEL_MASK: i32 = (1 << LEVEL_BITS) - 1;
    for (idx, &val) in o_abs.iter().enumerate() {
        if val > 0.0 {
            // The first pass already computed the exact inclusive end bound.
            // Store both bounds in the existing i32 scratch slot, not a new buffer.
            let cur = levels[idx] >> LEVEL_BITS;
            let end_level = levels[idx] & LEVEL_MASK;
            if end_level == cur {
                continue;
            }
            let value = val as f64;
            let dimension_key = (idx as u64) << LEVEL_BITS;
            if end_level == cur + 1 {
                let key = (end_level as f64 / value).to_bits();
                events.push((key & time_mask) | dimension_key | end_level as u64);
                continue;
            }
            let reciprocal = value.recip();
            // Map<RangeInclusive<i32>> has an exact size; Vec::extend reserves
            // once for this range and fills the already reserved event storage.
            events.extend((cur + 1..=end_level).map(|next_level| {
                let key = rescale_event_key(next_level, value, reciprocal, payload_mask);
                (key & time_mask) | dimension_key | next_level as u64
            }));
        }
    }
}

/// Scalar reference first pass of [`best_rescale_factor_into`]; every SIMD
/// level must reproduce this loop exactly, including the two division-based
/// boundary corrections and the element-order `f64` reductions.
#[allow(clippy::too_many_arguments)]
fn scalar_first_pass(
    o_abs: &[f32],
    t_start: f64,
    t_end: f64,
    max_level: i32,
    levels: &mut [i32],
    numerator: &mut f64,
    sqr_denominator: &mut f64,
) -> usize {
    const LEVEL_BITS: u32 = 9;
    let mut required_events = 0usize;
    for (idx, &val) in o_abs.iter().enumerate() {
        let cur = ((t_start * val as f64) + K_EPS) as i32;
        levels[idx] = cur << LEVEL_BITS;
        *sqr_denominator += (cur * cur + cur) as f64;
        *numerator += (cur as f64 + 0.5) * val as f64;
        if val > 0.0 {
            // 旧堆路径会无条件插入每个维度的第一个事件；只有
            // 处理该事件后才检查饱和上限，因此 cur 已达到上限时
            // 仍需保留这一个越界事件以保持 bit-exact 结果。
            let last_level = if cur < max_level { max_level } else { cur + 1 };
            // 乘法只估算最后一个事件的位置，边界用原来的除法条件
            // 校正，避免为预计数重新计算每个事件的阈值。
            let mut end_level = ((t_end * val as f64).ceil() as i32 - 1)
                .min(last_level)
                .max(cur);
            while end_level > cur && end_level as f64 / val as f64 >= t_end {
                end_level -= 1;
            }
            while end_level < last_level && (end_level + 1) as f64 / (val as f64) < t_end
            {
                end_level += 1;
            }
            levels[idx] |= end_level;
            required_events += (end_level - cur) as usize;
        }
    }
    required_events
}

/// 使用复用的事件缓冲区搜索缩放因子。
///
/// 每个维度的事件序列是单调的。先把有限位宽范围内的事件一次性写入
/// 连续数组，再按浮点 key 排序，比每个事件都维护二叉堆更快；事件序列
/// 和旧堆路径完全相同，因此不会改变最优缩放因子。
fn best_rescale_factor_into(
    o_abs: &[f32],
    ex_bits: usize,
    levels: &mut Vec<i32>,
    events: &mut Vec<u64>,
    sorted: &mut Vec<u64>,
    level: SimdLevel,
) -> f64 {
    // The packed event key reserves 9 level bits, so the optimised path only
    // covers ex_bits <= 8. The builder supports 1/3/7; wider public configs
    // keep the legacy heap search to preserve the 1..=16 quantiser range.
    if ex_bits > 8 {
        return best_rescale_factor_heap(o_abs, ex_bits);
    }
    let dim = o_abs.len();
    let max_o = o_abs.iter().cloned().fold(0.0f32, f32::max) as f64;
    if max_o <= f64::EPSILON {
        return 1.0;
    }

    let table_idx = ex_bits.min(K_TIGHT_START.len() - 1);
    let t_end = (((1 << ex_bits) - 1) as f64 + K_NENUM) / max_o;
    let t_start = t_end * K_TIGHT_START[table_idx];
    let max_level = (1 << ex_bits) - 1;
    // 低 9 位保存事件 level，后面保存维度编号；其余高位保存正 f64
    // 阈值的高位。高位相同的事件稍后用原始除法精确重排。
    const LEVEL_BITS: u32 = 9;
    const LEVEL_MASK: u64 = (1 << LEVEL_BITS) - 1;
    assert!(dim <= (u64::MAX >> LEVEL_BITS) as usize);
    let index_bits = usize::BITS - (dim - 1).leading_zeros();
    let payload_bits = index_bits + LEVEL_BITS;
    let payload_mask = u64::MAX >> (64 - payload_bits);
    let time_mask = !payload_mask;

    levels.resize(dim, 0);
    events.clear();
    let mut sqr_denominator = dim as f64 * 0.25;
    let mut numerator = 0.0f64;
    let required_events = {
        #[cfg(target_arch = "x86_64")]
        match level {
            SimdLevel::Avx512 => {
                // SAFETY: `level` was derived from feature detection, and the
                // kernel bounds every access by `o_abs.len()`/`levels.len()`.
                unsafe {
                    x86_simd::rescale_first_pass_avx512(
                        o_abs,
                        t_start,
                        t_end,
                        max_level,
                        levels,
                        &mut numerator,
                        &mut sqr_denominator,
                    )
                }
            }
            SimdLevel::Avx2 => {
                // SAFETY: as above, AVX2 was detected before this level is chosen.
                unsafe {
                    x86_simd::rescale_first_pass_avx2(
                        o_abs,
                        t_start,
                        t_end,
                        max_level,
                        levels,
                        &mut numerator,
                        &mut sqr_denominator,
                    )
                }
            }
            SimdLevel::Scalar => scalar_first_pass(
                o_abs,
                t_start,
                t_end,
                max_level,
                levels,
                &mut numerator,
                &mut sqr_denominator,
            ),
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            let _ = level;
            scalar_first_pass(
                o_abs,
                t_start,
                t_end,
                max_level,
                levels,
                &mut numerator,
                &mut sqr_denominator,
            )
        }
    };
    // 先精确预留事件容量，避免 Vec 按 2 倍策略增长造成每个 worker
    // 长期保留多余的排序缓冲区。
    events.reserve_exact(required_events);
    generate_rescale_events(o_abs, levels, payload_mask, time_mask, events, level);

    sort_rescale_events(events, sorted);
    let event_time = |event: u64| {
        let idx = ((event & payload_mask) >> LEVEL_BITS) as usize;
        (event & LEVEL_MASK) as f64 / o_abs[idx] as f64
    };
    let mut group_start = 0;
    while group_start < events.len() {
        let prefix = events[group_start] & time_mask;
        let mut group_end = group_start + 1;
        while group_end < events.len() && events[group_end] & time_mask == prefix {
            group_end += 1;
        }
        if group_end - group_start > 1 {
            events[group_start..group_end].sort_unstable_by(|&a, &b| {
                event_time(a).total_cmp(&event_time(b)).then_with(|| {
                    ((a & payload_mask) >> LEVEL_BITS)
                        .cmp(&((b & payload_mask) >> LEVEL_BITS))
                })
            });
        }
        group_start = group_end;
    }

    let mut max_ip = 0.0f64;
    let mut conservative_max_squared = 0.0f64;
    // An event always has a positive level. Remember its packed key and divide
    // only for the final winner, instead of every intermediate improvement.
    let mut winning_event = 0u64;
    for &event in events.iter() {
        let idx = ((event & payload_mask) >> LEVEL_BITS) as usize;
        // level 就是旧路径处理这个事件后的 levels[idx]，直接读取即可，
        // 不必再对 level 数组做随机读改写。
        let update = event & LEVEL_MASK;
        sqr_denominator += 2.0 * update as f64;
        numerator += o_abs[idx] as f64;

        // Screen only definite losers. Positive finite f32 magnitudes and
        // bounded levels keep these binary64 products normal and finite.
        // The downward margin covers rounding in sqrt, division and both
        // squared comparisons; near ties still use the original exact score.
        if numerator * numerator < conservative_max_squared * sqr_denominator {
            continue;
        }
        let cur_ip = numerator / sqr_denominator.sqrt();
        if cur_ip > max_ip {
            max_ip = cur_ip;
            conservative_max_squared = (cur_ip * cur_ip) * (1.0 - 16.0 * f64::EPSILON);
            winning_event = event;
        }
    }

    let best_t = if winning_event == 0 {
        t_start
    } else {
        event_time(winning_event)
    };
    if best_t <= 0.0 {
        t_start.max(f64::EPSILON)
    } else {
        best_t
    }
}

fn quantize_ex_with_inv(
    o_abs: &[f32],
    residual: &[f32],
    ex_bits: usize,
    t: f64,
    level: SimdLevel,
) -> (Vec<u16>, f32) {
    let mut code = Vec::new();
    let ipnorm_inv =
        quantize_ex_with_inv_into(o_abs, residual, ex_bits, t, &mut code, level);
    (code, ipnorm_inv)
}

fn quantize_ex_with_inv_into(
    o_abs: &[f32],
    residual: &[f32],
    ex_bits: usize,
    t: f64,
    code: &mut Vec<u16>,
    level: SimdLevel,
) -> f32 {
    let dim = o_abs.len();
    code.resize(dim, 0);
    if dim == 0 {
        return 1.0;
    }

    let max_val = (1 << ex_bits) - 1;
    let ipnorm = quantize_ex_reduction(o_abs, residual, t, max_val, code, level);

    let mut ipnorm_inv = if ipnorm.is_finite() && ipnorm > 0.0 {
        (1.0 / ipnorm) as f32
    } else {
        1.0
    };

    if !ipnorm_inv.is_finite() {
        ipnorm_inv = 1.0;
    }
    ipnorm_inv
}

fn compute_extended_factors(
    residual: &[f32],
    centroid: &[f32],
    binary_code: &[u8],
    ex_code: &[u16],
    ipnorm_inv: f32,
    metric: Metric,
    ex_bits: usize,
) -> (f32, f32) {
    let dim = residual.len();
    let cb = -((1 << ex_bits) as f32 - 0.5);
    let xu_cb: Vec<f32> = (0..dim)
        .map(|i| {
            let total = ex_code[i] as u32 + ((binary_code[i] as u32) << ex_bits);
            total as f32 + cb
        })
        .collect();

    let l2_sqr = l2_norm_sqr(residual);
    let l2_norm = l2_sqr.sqrt();
    let xu_cb_norm_sqr = l2_norm_sqr(&xu_cb);
    let ip_resi_xucb = dot(residual, &xu_cb);
    let ip_cent_xucb = dot(centroid, &xu_cb);
    let dot_residual_centroid = dot(residual, centroid);

    let mut denom = ip_resi_xucb * ip_resi_xucb;
    if denom <= f32::EPSILON {
        denom = f32::INFINITY;
    }

    let mut tmp_error = 0.0f32;
    if dim > 1 {
        let ratio = ((l2_sqr * xu_cb_norm_sqr) / denom) - 1.0;
        if ratio > 0.0 {
            tmp_error = l2_norm
                * K_CONST_EPSILON
                * ((ratio / ((dim - 1) as f32)).max(0.0)).sqrt();
        }
    }

    let safe_denom = if ip_resi_xucb.abs() <= f32::EPSILON {
        f32::INFINITY
    } else {
        ip_resi_xucb
    };

    let (f_add_ex, f_rescale_ex) = match metric {
        Metric::L2 => {
            let f_add = l2_sqr + 2.0 * l2_sqr * ip_cent_xucb / safe_denom;
            let f_rescale = -2.0 * l2_norm * ipnorm_inv;
            (f_add, f_rescale)
        }
        Metric::InnerProduct => {
            let f_add = 1.0 - dot_residual_centroid + l2_sqr * ip_cent_xucb / safe_denom;
            let f_rescale = -l2_norm * ipnorm_inv;
            (f_add, f_rescale)
        }
    };

    let _ = tmp_error; // retain structure parity; tmp_error may be used in future

    (f_add_ex, f_rescale_ex)
}

fn compute_extended_factors_precomputed(
    residual: &[f32],
    centroid: &[f32],
    xu_cb: &[f32],
    l2_sqr: f32,
    dot_residual_centroid: f32,
    ipnorm_inv: f32,
    metric: Metric,
) -> (f32, f32) {
    let l2_norm = l2_sqr.sqrt();
    let ip_resi_xucb = dot(residual, xu_cb);
    let ip_cent_xucb = dot(centroid, xu_cb);
    let safe_denom = if ip_resi_xucb.abs() <= f32::EPSILON {
        f32::INFINITY
    } else {
        ip_resi_xucb
    };
    match metric {
        Metric::L2 => (
            l2_sqr + 2.0 * l2_sqr * ip_cent_xucb / safe_denom,
            -2.0 * l2_norm * ipnorm_inv,
        ),
        Metric::InnerProduct => (
            1.0 - dot_residual_centroid + l2_sqr * ip_cent_xucb / safe_denom,
            -l2_norm * ipnorm_inv,
        ),
    }
}

/// Reconstruct a vector from its quantised representation and centroid (in rotated space).
///
/// This reconstructs the vector in the **rotated space**. To get the original vector,
/// you need to apply inverse rotation to the result.
#[allow(dead_code)]
pub(crate) fn reconstruct_into(
    centroid: &[f32],
    quantized: &QuantizedVector,
    output: &mut [f32],
) {
    assert_eq!(centroid.len(), quantized.dim);
    assert_eq!(output.len(), centroid.len());

    let binary_code = quantized.unpack_binary_code();
    let ex_code = quantized.unpack_ex_code();

    for i in 0..centroid.len() {
        let total_code =
            (ex_code[i] as u32 + ((binary_code[i] as u32) << quantized.ex_bits)) as f32;
        output[i] = centroid[i] + quantized.delta * total_code + quantized.vl;
    }
}

/// Compute a constant scaling factor for faster quantization.
///
/// This function samples random normalized vectors and computes the average optimal
/// scaling factor. Using this constant factor for all vectors is 100-500x faster
/// than computing the optimal factor per-vector, with <1% accuracy loss.
///
/// # Arguments
/// * `dim` - Vector dimensionality
/// * `ex_bits` - Number of extended bits for quantization
/// * `seed` - Random seed for reproducibility
///
/// # Returns
/// Average optimal scaling factor across 100 random samples
pub fn compute_const_scaling_factor(dim: usize, ex_bits: usize, seed: u64) -> f32 {
    use rand::prelude::*;
    use rand_distr::{Distribution, Normal};

    const NUM_SAMPLES: usize = 100;

    let mut rng = StdRng::seed_from_u64(seed);
    let normal = Normal::new(0.0, 1.0).expect("failed to create normal distribution");

    let mut sum_t = 0.0f64;

    for _ in 0..NUM_SAMPLES {
        // Generate random Gaussian vector
        let vec: Vec<f32> = (0..dim).map(|_| normal.sample(&mut rng) as f32).collect();

        // Normalize and take absolute value
        let norm = vec.iter().map(|x| x * x).sum::<f32>().sqrt();
        if norm <= f32::EPSILON {
            continue;
        }

        let normalized_abs: Vec<f32> = vec.iter().map(|x| (x / norm).abs()).collect();

        // Compute optimal scaling factor for this random vector
        let t = best_rescale_factor(&normalized_abs, ex_bits, simd_level());
        sum_t += t;
    }

    (sum_t / NUM_SAMPLES as f64) as f32
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    /// The scratch-based path used by the streaming builder must produce the
    /// same packed bytes and scalar parameters as the allocating public path.
    #[test]
    fn parts_path_matches_allocating_path() {
        let mut rng = StdRng::seed_from_u64(781);
        for &dim in &[1usize, 4, 16, 17, 32, 64, 960] {
            for total_bits in 1..=9 {
                // The C++-compatible 1/2/6-bit layouts require dim % 16 == 0.
                if matches!(total_bits, 2 | 3 | 7) && !dim.is_multiple_of(16) {
                    continue;
                }
                for metric in [Metric::L2, Metric::InnerProduct] {
                    let data: Vec<f32> =
                        (0..dim).map(|_| rng.gen_range(-1.0..1.0)).collect();
                    let centroid: Vec<f32> =
                        (0..dim).map(|_| rng.gen_range(-1.0..1.0)).collect();
                    for faster in [false, true] {
                        let config = if faster {
                            RabitqConfig::faster(dim, total_bits, 42)
                        } else {
                            RabitqConfig::new(total_bits)
                        };
                        let expected =
                            quantize_with_centroid(&data, &centroid, &config, metric);
                        let mut scratch = QuantizeScratch::new(dim);
                        let params = quantize_with_centroid_parts_into(
                            &data,
                            &centroid,
                            &config,
                            metric,
                            &mut scratch,
                        );
                        assert_eq!(
                            scratch.packed_binary, expected.binary_code_packed,
                            "binary dim={dim} bits={total_bits} metric={metric:?} faster={faster}"
                        );
                        assert_eq!(
                            scratch.packed_ex, expected.ex_code_packed,
                            "ex dim={dim} bits={total_bits} metric={metric:?} faster={faster}"
                        );
                        let pairs = [
                            (params.f_add, expected.f_add),
                            (params.f_rescale, expected.f_rescale),
                            (params.f_error, expected.f_error),
                            (params.delta, expected.delta),
                            (params.vl, expected.vl),
                            (params.f_add_ex, expected.f_add_ex),
                            (params.f_rescale_ex, expected.f_rescale_ex),
                        ];
                        for (actual, want) in pairs {
                            assert_eq!(
                                actual.to_bits(),
                                want.to_bits(),
                                "param dim={dim} bits={total_bits} metric={metric:?} faster={faster}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn packed_event_rescale_matches_legacy_heap() {
        let mut rng = StdRng::seed_from_u64(20481);
        for ex_bits in 1..=8 {
            for dim in [16usize, 64, 257, 960] {
                for case in 0..24 {
                    let mut values: Vec<f32> =
                        (0..dim).map(|_| rng.gen_range(0.0..1.0)).collect();
                    let norm = values.iter().map(|v| v * v).sum::<f32>().sqrt();
                    for value in &mut values {
                        *value /= norm;
                    }
                    if case == 0 {
                        values.fill(0.0);
                    } else if case == 1 {
                        let first = values[0];
                        values.fill(first);
                    }
                    let fast = best_rescale_factor(&values, ex_bits, SimdLevel::Scalar);
                    let legacy = best_rescale_factor_heap(&values, ex_bits);
                    assert_eq!(
                        fast.to_bits(),
                        legacy.to_bits(),
                        "ex_bits={ex_bits} dim={dim} case={case}"
                    );
                }
            }
        }
    }

    #[test]
    fn reused_scratch_clears_zero_residual_codes() {
        let dim = 16;
        let config = RabitqConfig::new(7);
        let mut scratch = QuantizeScratch::new(dim);
        let centroid = vec![0.5f32; dim];
        let data: Vec<f32> = (0..dim).map(|i| i as f32 * 0.01).collect();
        let _ = quantize_with_centroid_parts_into(
            &data,
            &centroid,
            &config,
            Metric::L2,
            &mut scratch,
        );
        assert!(scratch.ex_code.iter().any(|&code| code != 0));
        let _ = quantize_with_centroid_parts_into(
            &centroid,
            &centroid,
            &config,
            Metric::L2,
            &mut scratch,
        );
        assert!(scratch.ex_code.iter().all(|&code| code == 0));
    }
}

/// Bit-exactness tests for the runtime-dispatched quantiser kernels.
///
/// Every kernel is required to reproduce the portable scalar loop it replaces
/// operation for operation, so the scalar reference below is compared against
/// the AVX2 and AVX-512 paths for random data and for the degenerate inputs the
/// quantiser can be fed (all-zero residual, negative-heavy, tiny dimensions,
/// dimensions that are not a multiple of the vector width).
#[cfg(test)]
mod simd_parity_tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    const ALL_LEVELS: [SimdLevel; 3] =
        [SimdLevel::Scalar, SimdLevel::Avx2, SimdLevel::Avx512];

    /// Levels this host can execute, always including the scalar reference.
    fn levels() -> Vec<SimdLevel> {
        ALL_LEVELS
            .into_iter()
            .filter(|&level| simd_level_available(level))
            .collect()
    }

    fn reference_sign(residual: &[f32], binary: &mut [u8], one_bit: &mut [f32]) {
        for (i, &value) in residual.iter().enumerate() {
            let bit = (value >= 0.0) as u8;
            binary[i] = bit;
            one_bit[i] = bit as f32 - 0.5;
        }
    }

    #[test]
    fn sign_binary_one_bit_parity() {
        let mut rng = StdRng::seed_from_u64(0x5157_0001);
        for dim in [1usize, 7, 8, 15, 16, 17, 31, 120, 128, 129] {
            for case in 0..6 {
                let residual: Vec<f32> = (0..dim)
                    .map(|i| match case {
                        0 => rng.gen_range(-1.0f32..1.0),
                        1 => -rng.gen_range(0.0f32..2.0),
                        2 => 0.0,
                        3 => {
                            if i % 2 == 0 {
                                -0.0
                            } else {
                                rng.gen_range(-3.0f32..3.0)
                            }
                        }
                        4 => {
                            if i % 3 == 0 {
                                f32::NEG_INFINITY
                            } else {
                                f32::INFINITY
                            }
                        }
                        _ => {
                            if i % 4 == 0 {
                                1.0
                            } else if i % 4 == 1 {
                                -1.0
                            } else {
                                0.0
                            }
                        }
                    })
                    .collect();
                let mut expected_binary = vec![0u8; dim];
                let mut expected_one_bit = vec![0f32; dim];
                reference_sign(&residual, &mut expected_binary, &mut expected_one_bit);
                for level in levels() {
                    let mut binary = vec![9u8; dim];
                    let mut one_bit = vec![f32::NAN; dim];
                    sign_binary_one_bit_into(&residual, &mut binary, &mut one_bit, level);
                    assert_eq!(
                        binary, expected_binary,
                        "binary dim={dim} case={case} level={level:?}"
                    );
                    for (i, (actual, expected)) in
                        one_bit.iter().zip(&expected_one_bit).enumerate()
                    {
                        assert_eq!(
                            actual.to_bits(),
                            expected.to_bits(),
                            "one_bit dim={dim} case={case} i={i} level={level:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn normalize_abs_parity() {
        let mut rng = StdRng::seed_from_u64(0x5157_0002);
        for dim in [1usize, 7, 8, 15, 16, 17, 120, 128, 129] {
            for &norm in &[1.0f32, 0.25, 3.75, 1e-3, 1e3] {
                let residual: Vec<f32> =
                    (0..dim).map(|_| rng.gen_range(-1.0f32..1.0)).collect();
                let mut expected = vec![0f32; dim];
                for (dst, &value) in expected.iter_mut().zip(&residual) {
                    *dst = value.abs() / norm;
                }
                for level in levels() {
                    let mut actual = vec![f32::NAN; dim];
                    normalize_abs_into(&residual, norm, &mut actual, level);
                    for (i, (actual, expected)) in
                        actual.iter().zip(&expected).enumerate()
                    {
                        assert_eq!(
                            actual.to_bits(),
                            expected.to_bits(),
                            "dim={dim} norm={norm} i={i} level={level:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn extended_values_parity() {
        let mut rng = StdRng::seed_from_u64(0x5157_0003);
        for dim in [1usize, 7, 8, 15, 16, 17, 120, 128, 129] {
            for ex_bits in 0..=8usize {
                let max_val = (1usize << ex_bits) - 1;
                let ex_code: Vec<u16> = (0..dim)
                    .map(|_| {
                        if max_val == 0 {
                            0
                        } else {
                            rng.gen_range(0..=max_val) as u16
                        }
                    })
                    .collect();
                let binary: Vec<u8> = (0..dim).map(|_| rng.gen_range(0..=1u8)).collect();
                let cb = -((1 << ex_bits) as f32 - 0.5);
                let mut expected = vec![0f32; dim];
                for i in 0..dim {
                    let total = ex_code[i] as u32 + ((binary[i] as u32) << ex_bits);
                    expected[i] = total as f32 + cb;
                }
                for level in levels() {
                    let mut actual = vec![f32::NAN; dim];
                    extended_values_into(
                        &ex_code,
                        &binary,
                        ex_bits as u32,
                        cb,
                        &mut actual,
                        level,
                    );
                    for (i, (actual, expected)) in
                        actual.iter().zip(&expected).enumerate()
                    {
                        assert_eq!(
                            actual.to_bits(),
                            expected.to_bits(),
                            "dim={dim} ex_bits={ex_bits} i={i} level={level:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn quantize_ex_parity() {
        let mut rng = StdRng::seed_from_u64(0x5157_0004);
        for dim in [1usize, 4, 7, 8, 15, 16, 17, 120, 128, 129] {
            for &ex_bits in &[1usize, 2, 6, 8] {
                let max_val = ((1usize << ex_bits) - 1) as i32;
                for case in 0..9 {
                    let o_abs: Vec<f32> = (0..dim)
                        .map(|i| match case {
                            0 => rng.gen_range(0.0f32..1.0),
                            1 => 0.0,
                            2 => rng.gen_range(0.0f32..1e-6),
                            3 => rng.gen_range(-1.0f32..1.0),
                            4 => 1e30,
                            5 => 1e-30,
                            6 => {
                                if i % 2 == 0 {
                                    0.0
                                } else {
                                    rng.gen_range(0.0f32..10.0)
                                }
                            }
                            7 => -1e30,
                            _ => f32::MAX,
                        })
                        .collect();
                    let residual: Vec<f32> =
                        (0..dim).map(|_| rng.gen_range(-1.0f32..1.0)).collect();
                    for &t in &[0.0f64, 0.1, 1.0, 7.3, 1e6] {
                        let mut expected_code = Vec::new();
                        let expected_ipnorm = quantize_ex_with_inv_into(
                            &o_abs,
                            &residual,
                            ex_bits,
                            t,
                            &mut expected_code,
                            SimdLevel::Scalar,
                        );
                        // Compare the raw reduction (pre-`1/ipnorm`) as well.
                        let mut raw_code = vec![0u16; dim];
                        let expected_raw = quantize_ex_reduction(
                            &o_abs,
                            &residual,
                            t,
                            max_val,
                            &mut raw_code,
                            SimdLevel::Scalar,
                        );
                        for level in levels() {
                            let mut actual_code = Vec::new();
                            let actual_ipnorm = quantize_ex_with_inv_into(
                                &o_abs,
                                &residual,
                                ex_bits,
                                t,
                                &mut actual_code,
                                level,
                            );
                            assert_eq!(
                                actual_code, expected_code,
                                "code dim={dim} ex_bits={ex_bits} case={case} t={t} level={level:?}"
                            );
                            assert_eq!(
                                actual_ipnorm.to_bits(),
                                expected_ipnorm.to_bits(),
                                "ipnorm_inv dim={dim} ex_bits={ex_bits} case={case} t={t} level={level:?}"
                            );
                            let mut actual_raw_code = vec![0u16; dim];
                            let actual_raw = quantize_ex_reduction(
                                &o_abs,
                                &residual,
                                t,
                                max_val,
                                &mut actual_raw_code,
                                level,
                            );
                            assert_eq!(actual_raw_code, raw_code);
                            assert_eq!(
                                actual_raw.to_bits(),
                                expected_raw.to_bits(),
                                "ipnorm dim={dim} ex_bits={ex_bits} case={case} t={t} level={level:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn rescale_factor_parity() {
        let mut rng = StdRng::seed_from_u64(0x5157_0005);
        for ex_bits in 0..=8usize {
            for dim in [1usize, 7, 16, 64, 257, 960] {
                for case in 0..8 {
                    let mut values: Vec<f32> = match case {
                        0 => vec![0.0; dim],
                        1 => vec![1.0; dim],
                        2 => (0..dim).map(|_| rng.gen_range(0.0f32..1e-6)).collect(),
                        3 => (0..dim).map(|_| rng.gen_range(0.0f32..1.0)).collect(),
                        4 => (0..dim).map(|_| rng.gen_range(0.0f32..1e6)).collect(),
                        _ => (0..dim).map(|_| rng.gen_range(0.0f32..1.0)).collect(),
                    };
                    let norm = values.iter().map(|v| v * v).sum::<f32>().sqrt();
                    if norm > f32::EPSILON {
                        for value in &mut values {
                            *value /= norm;
                        }
                    }
                    let expected = best_rescale_factor_heap(&values, ex_bits);
                    for level in levels() {
                        let actual = best_rescale_factor(&values, ex_bits, level);
                        assert_eq!(
                            actual.to_bits(),
                            expected.to_bits(),
                            "ex_bits={ex_bits} dim={dim} case={case} level={level:?}"
                        );
                    }
                }
            }
        }
    }

    fn pipeline_case(
        dim: usize,
        total_bits: usize,
        metric: Metric,
        faster: bool,
        case: usize,
        rng: &mut StdRng,
    ) -> (Vec<f32>, Vec<f32>) {
        let centroid: Vec<f32> = (0..dim).map(|_| rng.gen_range(-1.0f32..1.0)).collect();
        let data: Vec<f32> = (0..dim)
            .map(|i| match case {
                0 => rng.gen_range(-1.0f32..1.0),
                1 => centroid[i],
                2 => centroid[i] - rng.gen_range(0.0f32..2.0),
                3 => centroid[i] + rng.gen_range(-1e-7f32..1e-7),
                4 => {
                    if i % 2 == 0 {
                        centroid[i] + 0.5
                    } else {
                        centroid[i] - 0.5
                    }
                }
                _ => rng.gen_range(-0.01f32..0.01),
            })
            .collect();
        // Keep the unused knobs visible in the signature so call sites stay
        // explicit about the configuration under test.
        let _ = (total_bits, metric, faster);
        (data, centroid)
    }

    #[test]
    fn parts_pipeline_parity() {
        let mut rng = StdRng::seed_from_u64(0x5157_0006);
        let mut checked = 0usize;
        for dim in [4usize, 7, 16, 17, 120, 128] {
            for total_bits in 1..=9usize {
                // The C++-compatible 1/2/6-bit layouts require dim % 16 == 0.
                if matches!(total_bits, 2 | 3 | 7) && !dim.is_multiple_of(16) {
                    continue;
                }
                for metric in [Metric::L2, Metric::InnerProduct] {
                    for faster in [false, true] {
                        let config = if faster {
                            RabitqConfig::faster(dim, total_bits, 42)
                        } else {
                            RabitqConfig::new(total_bits)
                        };
                        for case in 0..6 {
                            let (data, centroid) = pipeline_case(
                                dim, total_bits, metric, faster, case, &mut rng,
                            );
                            let mut expected: Option<(Vec<u8>, Vec<u8>, [u64; 7])> = None;
                            for level in levels() {
                                let mut scratch = QuantizeScratch::new(dim);
                                let params = quantize_with_centroid_parts_into_with_level(
                                    &data,
                                    &centroid,
                                    &config,
                                    metric,
                                    &mut scratch,
                                    level,
                                );
                                let bits = [
                                    params.f_add.to_bits() as u64,
                                    params.f_rescale.to_bits() as u64,
                                    params.f_error.to_bits() as u64,
                                    params.delta.to_bits() as u64,
                                    params.vl.to_bits() as u64,
                                    params.f_add_ex.to_bits() as u64,
                                    params.f_rescale_ex.to_bits() as u64,
                                ];
                                let actual = (
                                    scratch.packed_binary.clone(),
                                    scratch.packed_ex.clone(),
                                    bits,
                                );
                                match &expected {
                                    None => expected = Some(actual),
                                    Some(expected) => {
                                        assert_eq!(
                                            actual.0, expected.0,
                                            "packed_binary dim={dim} bits={total_bits} metric={metric:?} faster={faster} case={case} level={level:?}"
                                        );
                                        assert_eq!(
                                            actual.1, expected.1,
                                            "packed_ex dim={dim} bits={total_bits} metric={metric:?} faster={faster} case={case} level={level:?}"
                                        );
                                        assert_eq!(
                                            actual.2, expected.2,
                                            "factors dim={dim} bits={total_bits} metric={metric:?} faster={faster} case={case} level={level:?}"
                                        );
                                    }
                                }
                                checked += 1;
                            }
                        }
                    }
                }
            }
        }
        assert!(checked > 0);
    }

    #[test]
    fn allocating_pipeline_parity() {
        let mut rng = StdRng::seed_from_u64(0x5157_0007);
        let mut checked = 0usize;
        for dim in [7usize, 16, 120, 128] {
            for total_bits in 1..=9usize {
                if matches!(total_bits, 2 | 3 | 7) && !dim.is_multiple_of(16) {
                    continue;
                }
                for metric in [Metric::L2, Metric::InnerProduct] {
                    for faster in [false, true] {
                        let config = if faster {
                            RabitqConfig::faster(dim, total_bits, 7)
                        } else {
                            RabitqConfig::new(total_bits)
                        };
                        for case in 0..5 {
                            let (data, centroid) = pipeline_case(
                                dim, total_bits, metric, faster, case, &mut rng,
                            );
                            let mut expected: Option<QuantizedVector> = None;
                            for level in levels() {
                                let actual = quantize_with_centroid_with_level(
                                    &data, &centroid, &config, metric, level,
                                );
                                match &expected {
                                    None => expected = Some(actual),
                                    Some(expected) => {
                                        assert_eq!(
                                            actual.binary_code_packed,
                                            expected.binary_code_packed,
                                            "binary dim={dim} bits={total_bits} metric={metric:?} faster={faster} case={case} level={level:?}"
                                        );
                                        assert_eq!(
                                            actual.ex_code_packed,
                                            expected.ex_code_packed,
                                            "ex dim={dim} bits={total_bits} metric={metric:?} faster={faster} case={case} level={level:?}"
                                        );
                                        assert_eq!(actual.ex_bits, expected.ex_bits);
                                        assert_eq!(actual.dim, expected.dim);
                                        let expected_bits = [
                                            expected.delta.to_bits(),
                                            expected.vl.to_bits(),
                                            expected.f_add.to_bits(),
                                            expected.f_rescale.to_bits(),
                                            expected.f_error.to_bits(),
                                            expected.f_add_ex.to_bits(),
                                            expected.f_rescale_ex.to_bits(),
                                            expected.residual_norm.to_bits(),
                                        ];
                                        let actual_bits = [
                                            actual.delta.to_bits(),
                                            actual.vl.to_bits(),
                                            actual.f_add.to_bits(),
                                            actual.f_rescale.to_bits(),
                                            actual.f_error.to_bits(),
                                            actual.f_add_ex.to_bits(),
                                            actual.f_rescale_ex.to_bits(),
                                            actual.residual_norm.to_bits(),
                                        ];
                                        assert_eq!(
                                            actual_bits, expected_bits,
                                            "factors dim={dim} bits={total_bits} metric={metric:?} faster={faster} case={case} level={level:?}"
                                        );
                                    }
                                }
                                checked += 1;
                            }
                        }
                    }
                }
            }
        }
        assert!(checked > 0);
    }

    #[test]
    fn event_sort_matches_std_sort() {
        use rand::RngCore;
        let mut rng = StdRng::seed_from_u64(0x5157_0008);
        let mut cases: Vec<Vec<u64>> = Vec::new();
        // Small inputs take the comparison-sort fallback.
        cases.push(Vec::new());
        cases.push(vec![1]);
        cases.push((0..17).map(|_| rng.next_u64()).collect());
        // Keys with the quantiser shape (identical top byte) plus arbitrary keys.
        for len in [255usize, 256, 257, 1219, 4096] {
            let base = 0x4023_4567_89ab_cdefu64;
            cases.push(
                (0..len)
                    .map(|i| {
                        ((base + i as u64 * 1_000_003) & !0xFFFF) | (i as u64 & 0xFFFF)
                    })
                    .collect(),
            );
            cases.push((0..len).map(|_| rng.next_u64()).collect());
            cases.push(
                (0..len)
                    .map(|_| (rng.next_u64() & !0xFFFF) | (rng.next_u64() & 0xFFFF))
                    .collect(),
            );
        }
        let mut reversed: Vec<u64> =
            (0..1000).map(|i| 0x4000_0000_0000_0000 + i * 7).collect();
        reversed.reverse();
        cases.push(reversed);
        let mut sorted_keys: Vec<u64> =
            (0..1000).map(|i| 0x4000_0000_0000_0000 + i * 9).collect();
        sorted_keys.sort_unstable();
        cases.push(sorted_keys);

        let mut scratch = Vec::new();
        for mut keys in cases {
            let mut expected = keys.clone();
            expected.sort_unstable();
            sort_rescale_events(&mut keys, &mut scratch);
            assert_eq!(keys, expected, "len={}", expected.len());
        }
    }

    #[test]
    fn avx512_kill_switch_parsing() {
        use std::ffi::OsStr;
        assert!(!parse_disable_avx512(None));
        assert!(!parse_disable_avx512(Some(OsStr::new(""))));
        assert!(!parse_disable_avx512(Some(OsStr::new("0"))));
        assert!(parse_disable_avx512(Some(OsStr::new("1"))));
        assert!(parse_disable_avx512(Some(OsStr::new("true"))));
    }
}
