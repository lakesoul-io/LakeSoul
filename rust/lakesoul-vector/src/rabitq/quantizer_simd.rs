//! AVX2 / AVX-512 kernels for the RaBitQ quantiser hot path.
//!
//! Every kernel reproduces the scalar loop it replaces operation by operation:
//! the same per-lane IEEE-754 operations (no FMA contraction, no reassociation)
//! and the same left-to-right accumulation order for the `f64` reductions. The
//! scalar loops in `quantizer.rs` therefore stay the reference implementation
//! and the fallback, and `ex_code`, the packed bytes and every returned factor
//! are bit-identical across the scalar, AVX2 and AVX-512 paths.
//!
//! The module is only compiled on `x86_64`; callers gate each `unsafe` call on
//! `SimdLevel`, which `quantizer::simd_level` derives from
//! `is_x86_feature_detected!` (and the `LAKESOUL_VECTOR_DISABLE_AVX512`
//! kill-switch). All pointers are bounded by the slice lengths handed in.

#![allow(unsafe_op_in_unsafe_fn)]

use std::arch::x86_64::*;

use super::K_EPS;

/// `binary[i] = (residual[i] >= 0.0) as u8`, `one_bit[i] = bit as f32 - 0.5`.
///
/// `>=` is false for NaN (same as the scalar comparison), so NaN residuals get
/// bit 0 exactly like the scalar path.
#[inline]
#[target_feature(enable = "avx2")]
pub(super) unsafe fn sign_binary_one_bit_avx2(
    residual: &[f32],
    binary: &mut [u8],
    one_bit: &mut [f32],
) {
    let n = residual.len().min(binary.len()).min(one_bit.len());
    let chunks = n / 8;
    let zero = _mm256_setzero_ps();
    let half = _mm256_set1_ps(0.5);
    let one = _mm256_set1_ps(1.0);
    for c in 0..chunks {
        let base = c * 8;
        let v = _mm256_loadu_ps(residual.as_ptr().add(base));
        let ge = _mm256_cmp_ps::<_CMP_GE_OQ>(v, zero);
        let bit = _mm256_and_ps(ge, one);
        _mm256_storeu_ps(one_bit.as_mut_ptr().add(base), _mm256_sub_ps(bit, half));
        // Eight 0/1 bytes derived from the comparison mask; the scalar loop
        // writes exactly 0 or 1, and both consumers treat non-zero as set.
        let mask = _mm256_movemask_ps(ge) as usize;
        let packed = BYTE_TO_BINARY[mask];
        std::ptr::copy_nonoverlapping(packed.as_ptr(), binary.as_mut_ptr().add(base), 8);
    }
    for i in chunks * 8..n {
        let bit = (residual[i] >= 0.0) as u8;
        binary[i] = bit;
        one_bit[i] = bit as f32 - 0.5;
    }
}

/// AVX-512 variant of [`sign_binary_one_bit_avx2`]; sixteen lanes at a time.
#[inline]
#[target_feature(enable = "avx512f,avx512bw,avx512vl")]
pub(super) unsafe fn sign_binary_one_bit_avx512(
    residual: &[f32],
    binary: &mut [u8],
    one_bit: &mut [f32],
) {
    let n = residual.len().min(binary.len()).min(one_bit.len());
    let chunks = n / 16;
    let zero = _mm512_setzero_ps();
    let minus_half = _mm512_set1_ps(-0.5);
    let plus_half = _mm512_set1_ps(0.5);
    for c in 0..chunks {
        let base = c * 16;
        let v = _mm512_loadu_ps(residual.as_ptr().add(base));
        let ge = _mm512_cmp_ps_mask::<_CMP_GE_OQ>(v, zero);
        _mm512_storeu_ps(
            one_bit.as_mut_ptr().add(base),
            _mm512_mask_blend_ps(ge, minus_half, plus_half),
        );
        let bytes = _mm_maskz_set1_epi8(ge, 1);
        _mm_storeu_si128(binary.as_mut_ptr().add(base).cast(), bytes);
    }
    for i in chunks * 16..n {
        let bit = (residual[i] >= 0.0) as u8;
        binary[i] = bit;
        one_bit[i] = bit as f32 - 0.5;
    }
}

/// `normalized_abs[i] = residual[i].abs() / norm`.
///
/// `abs` is a sign-bit clear and `divps` is IEEE-754 correctly rounded, so each
/// lane matches the scalar `f32::abs` + `/`.
#[inline]
#[target_feature(enable = "avx2")]
pub(super) unsafe fn normalize_abs_avx2(
    residual: &[f32],
    norm: f32,
    normalized_abs: &mut [f32],
) {
    let n = residual.len().min(normalized_abs.len());
    let chunks = n / 8;
    let sign_mask = _mm256_castsi256_ps(_mm256_set1_epi32(0x7fff_ffff));
    let denom = _mm256_set1_ps(norm);
    for c in 0..chunks {
        let base = c * 8;
        let v = _mm256_loadu_ps(residual.as_ptr().add(base));
        let abs = _mm256_and_ps(v, sign_mask);
        _mm256_storeu_ps(
            normalized_abs.as_mut_ptr().add(base),
            _mm256_div_ps(abs, denom),
        );
    }
    for i in chunks * 8..n {
        normalized_abs[i] = residual[i].abs() / norm;
    }
}

/// AVX-512 variant of [`normalize_abs_avx2`]; sixteen lanes at a time.
#[inline]
#[target_feature(enable = "avx512f")]
pub(super) unsafe fn normalize_abs_avx512(
    residual: &[f32],
    norm: f32,
    normalized_abs: &mut [f32],
) {
    let n = residual.len().min(normalized_abs.len());
    let chunks = n / 16;
    let sign_mask = _mm512_set1_epi32(0x7fff_ffff);
    let denom = _mm512_set1_ps(norm);
    for c in 0..chunks {
        let base = c * 16;
        let v = _mm512_loadu_ps(residual.as_ptr().add(base));
        let abs =
            _mm512_castsi512_ps(_mm512_and_si512(_mm512_castps_si512(v), sign_mask));
        _mm512_storeu_ps(
            normalized_abs.as_mut_ptr().add(base),
            _mm512_div_ps(abs, denom),
        );
    }
    for i in chunks * 16..n {
        normalized_abs[i] = residual[i].abs() / norm;
    }
}

/// `out[i] = (ex_code[i] + (binary[i] << ex_bits)) as f32 + cb`.
///
/// Integer add/shift and the `u32 -> f32` conversion are exact for the code
/// ranges the quantiser produces, and `add_ps` matches the scalar `+ cb`.
#[inline]
#[target_feature(enable = "avx2")]
pub(super) unsafe fn extended_values_avx2(
    ex_code: &[u16],
    binary: &[u8],
    ex_bits: u32,
    cb: f32,
    out: &mut [f32],
) {
    let n = out.len().min(ex_code.len()).min(binary.len());
    let chunks = n / 8;
    let shift = _mm256_set1_epi32(ex_bits as i32);
    let cb_v = _mm256_set1_ps(cb);
    for c in 0..chunks {
        let base = c * 8;
        let ex = _mm256_cvtepu16_epi32(std::ptr::read_unaligned(
            ex_code.as_ptr().add(base).cast::<__m128i>(),
        ));
        let bits = _mm256_cvtepu8_epi32(_mm_loadl_epi64(
            binary.as_ptr().add(base).cast::<__m128i>(),
        ));
        let total = _mm256_add_epi32(ex, _mm256_sllv_epi32(bits, shift));
        let values = _mm256_add_ps(_mm256_cvtepi32_ps(total), cb_v);
        _mm256_storeu_ps(out.as_mut_ptr().add(base), values);
    }
    for i in chunks * 8..n {
        let total = ex_code[i] as u32 + ((binary[i] as u32) << ex_bits);
        out[i] = total as f32 + cb;
    }
}

/// AVX-512 variant of [`extended_values_avx2`]; sixteen lanes at a time.
#[inline]
#[target_feature(enable = "avx512f,avx512bw")]
pub(super) unsafe fn extended_values_avx512(
    ex_code: &[u16],
    binary: &[u8],
    ex_bits: u32,
    cb: f32,
    out: &mut [f32],
) {
    let n = out.len().min(ex_code.len()).min(binary.len());
    let chunks = n / 16;
    let shift = _mm512_set1_epi32(ex_bits as i32);
    let cb_v = _mm512_set1_ps(cb);
    for c in 0..chunks {
        let base = c * 16;
        let ex = _mm512_cvtepu16_epi32(std::ptr::read_unaligned(
            ex_code.as_ptr().add(base).cast::<__m256i>(),
        ));
        let bits = _mm512_cvtepu8_epi32(std::ptr::read_unaligned(
            binary.as_ptr().add(base).cast::<__m128i>(),
        ));
        let total = _mm512_add_epi32(ex, _mm512_sllv_epi32(bits, shift));
        let values = _mm512_add_ps(_mm512_cvtepi32_ps(total), cb_v);
        _mm512_storeu_ps(out.as_mut_ptr().add(base), values);
    }
    for i in chunks * 16..n {
        let total = ex_code[i] as u32 + ((binary[i] as u32) << ex_bits);
        out[i] = total as f32 + cb;
    }
}

/// Quantise `o_abs` into `code` and return the scalar `ipnorm` reduction.
///
/// Scalar reference (per element, left to right):
/// `cur = ((t * o_abs[i] as f64 + K_EPS) as i32).min(max_val)`,
/// `code[i] = cur as u16`, `ipnorm += (cur as f64 + 0.5) * o_abs[i] as f64`,
/// then `code[i] = (!code[i]) & max_val` for `residual[i] < 0.0`.
///
/// The vector path pre-clamps the product to `max_val` so the truncating
/// conversion is in range, and rewrites NaN lanes to 0.0 (`NaN as i32 == 0`);
/// that is exactly the scalar saturating cast plus `min`. The `f64` addends of
/// `ipnorm` are computed in SIMD but still summed one lane after another in the
/// original order, so the returned `f64` is bit-identical.
#[inline]
#[target_feature(enable = "avx2")]
pub(super) unsafe fn quantize_ex_avx2(
    o_abs: &[f32],
    residual: &[f32],
    t: f64,
    max_val: i32,
    code: &mut [u16],
) -> f64 {
    let n = o_abs.len().min(residual.len()).min(code.len());
    let chunks = n / 8;
    let t_v = _mm256_set1_pd(t);
    let keps = _mm256_set1_pd(K_EPS);
    let max_v = _mm256_set1_pd(max_val as f64);
    let zero_pd = _mm256_setzero_pd();
    let half = _mm256_set1_pd(0.5);
    let zero128 = _mm_setzero_ps();
    let max_u16 = _mm_set1_epi16(max_val as u16 as i16);
    let all_ones = _mm_set1_epi16(-1);
    let sign_guard = _mm_set1_epi16(if max_val > 0 { -1 } else { 0 });
    // gather the low u16 of four i32 lanes
    let low_u16 = _mm_setr_epi8(0, 1, 4, 5, 8, 9, 12, 13, -1, -1, -1, -1, -1, -1, -1, -1);
    let mut ipnorm = 0.0f64;
    let mut terms = [0.0f64; 8];
    for c in 0..chunks {
        let base = c * 8;
        let abs_ptr = o_abs.as_ptr().add(base);
        let a0 = _mm256_cvtps_pd(_mm_loadu_ps(abs_ptr));
        let a1 = _mm256_cvtps_pd(_mm_loadu_ps(abs_ptr.add(4)));
        let prod0 = _mm256_add_pd(_mm256_mul_pd(t_v, a0), keps);
        let prod1 = _mm256_add_pd(_mm256_mul_pd(t_v, a1), keps);
        let nan0 = _mm256_cmp_pd::<_CMP_UNORD_Q>(prod0, prod0);
        let nan1 = _mm256_cmp_pd::<_CMP_UNORD_Q>(prod1, prod1);
        // min(x, max) yields max for NaN lanes; NaN is then overwritten with 0.
        let clamp0 = _mm256_blendv_pd(_mm256_min_pd(prod0, max_v), zero_pd, nan0);
        let clamp1 = _mm256_blendv_pd(_mm256_min_pd(prod1, max_v), zero_pd, nan1);
        let cur0 = _mm256_cvttpd_epi32(clamp0);
        let cur1 = _mm256_cvttpd_epi32(clamp1);
        // (cur as f64 + 0.5) * o_abs: same f64 ops as the scalar loop.
        let term0 = _mm256_mul_pd(_mm256_add_pd(_mm256_cvtepi32_pd(cur0), half), a0);
        let term1 = _mm256_mul_pd(_mm256_add_pd(_mm256_cvtepi32_pd(cur1), half), a1);
        _mm256_storeu_pd(terms.as_mut_ptr(), term0);
        _mm256_storeu_pd(terms.as_mut_ptr().add(4), term1);
        for term in terms {
            ipnorm += term;
        }
        // Truncate each i32 to its low u16 (same wrap as `cur as u16`).
        let lo = _mm_shuffle_epi8(cur0, low_u16);
        let hi = _mm_shuffle_epi8(cur1, low_u16);
        let codes = _mm_unpacklo_epi64(lo, hi);
        // Sign fix: residual < 0 flips every stored bit inside max_val.
        let res0 = _mm_loadu_ps(residual.as_ptr().add(base));
        let res1 = _mm_loadu_ps(residual.as_ptr().add(base + 4));
        let neg0 = _mm_castps_si128(_mm_cmp_ps::<_CMP_LT_OQ>(res0, zero128));
        let neg1 = _mm_castps_si128(_mm_cmp_ps::<_CMP_LT_OQ>(res1, zero128));
        let neg0 = _mm_and_si128(neg0, _mm_set1_epi32(0xFFFF));
        let neg1 = _mm_and_si128(neg1, _mm_set1_epi32(0xFFFF));
        let nlo = _mm_shuffle_epi8(neg0, low_u16);
        let nhi = _mm_shuffle_epi8(neg1, low_u16);
        let neg = _mm_and_si128(_mm_unpacklo_epi64(nlo, nhi), sign_guard);
        // Scalar is `(!code) & max_val`, not `code ^ max_val`: the stored code
        // may still hold high bits when `cur` went negative, so invert first.
        let flipped = _mm_and_si128(_mm_xor_si128(codes, all_ones), max_u16);
        let codes = _mm_blendv_epi8(codes, flipped, neg);
        std::ptr::write_unaligned(code.as_mut_ptr().add(base).cast::<__m128i>(), codes);
    }
    for i in chunks * 8..n {
        let mut cur = (t * o_abs[i] as f64 + K_EPS) as i32;
        if cur > max_val {
            cur = max_val;
        }
        code[i] = cur as u16;
        ipnorm += (cur as f64 + 0.5) * o_abs[i] as f64;
        if max_val > 0 && residual[i] < 0.0 {
            code[i] = (!code[i]) & (max_val as u16);
        }
    }
    ipnorm
}

/// AVX-512 variant of [`quantize_ex_avx2`]; sixteen elements per iteration.
#[inline]
#[target_feature(enable = "avx512f,avx512bw,avx512dq,avx512vl")]
pub(super) unsafe fn quantize_ex_avx512(
    o_abs: &[f32],
    residual: &[f32],
    t: f64,
    max_val: i32,
    code: &mut [u16],
) -> f64 {
    let n = o_abs.len().min(residual.len()).min(code.len());
    let chunks = n / 16;
    let t_v = _mm512_set1_pd(t);
    let keps = _mm512_set1_pd(K_EPS);
    let max_v = _mm512_set1_pd(max_val as f64);
    let zero_pd = _mm512_setzero_pd();
    let half = _mm512_set1_pd(0.5);
    let zero256 = _mm256_setzero_ps();
    let max_u16 = _mm256_set1_epi16(max_val as u16 as i16);
    let all_ones = _mm256_set1_epi16(-1);
    let sign_guard: u16 = if max_val > 0 { 0xFFFF } else { 0 };
    let mut ipnorm = 0.0f64;
    let mut terms = [0.0f64; 16];
    for c in 0..chunks {
        let base = c * 16;
        let abs_ptr = o_abs.as_ptr().add(base);
        let a0 = _mm512_cvtps_pd(_mm256_loadu_ps(abs_ptr));
        let a1 = _mm512_cvtps_pd(_mm256_loadu_ps(abs_ptr.add(8)));
        let prod0 = _mm512_add_pd(_mm512_mul_pd(t_v, a0), keps);
        let prod1 = _mm512_add_pd(_mm512_mul_pd(t_v, a1), keps);
        let nan0 = _mm512_cmp_pd_mask::<_CMP_UNORD_Q>(prod0, prod0);
        let nan1 = _mm512_cmp_pd_mask::<_CMP_UNORD_Q>(prod1, prod1);
        // `min_pd` returns the second operand when either input is NaN, so the
        // NaN lanes are clamped to max_val and then overwritten with 0.0.
        let clamp0 = _mm512_mask_mov_pd(_mm512_min_pd(prod0, max_v), nan0, zero_pd);
        let clamp1 = _mm512_mask_mov_pd(_mm512_min_pd(prod1, max_v), nan1, zero_pd);
        let cur0 = _mm512_cvttpd_epi32(clamp0);
        let cur1 = _mm512_cvttpd_epi32(clamp1);
        let term0 = _mm512_mul_pd(_mm512_add_pd(_mm512_cvtepi32_pd(cur0), half), a0);
        let term1 = _mm512_mul_pd(_mm512_add_pd(_mm512_cvtepi32_pd(cur1), half), a1);
        _mm512_storeu_pd(terms.as_mut_ptr(), term0);
        _mm512_storeu_pd(terms.as_mut_ptr().add(8), term1);
        for term in terms {
            ipnorm += term;
        }
        let mut codes = _mm512_cvtepi32_epi16(_mm512_inserti64x4(
            _mm512_castsi256_si512(cur0),
            cur1,
            1,
        ));
        let res0 = _mm256_loadu_ps(residual.as_ptr().add(base));
        let res1 = _mm256_loadu_ps(residual.as_ptr().add(base + 8));
        let neg = ((_mm256_movemask_ps(_mm256_cmp_ps::<_CMP_LT_OQ>(res0, zero256))
            as u16)
            | ((_mm256_movemask_ps(_mm256_cmp_ps::<_CMP_LT_OQ>(res1, zero256)) as u16)
                << 8))
            & sign_guard;
        // Scalar is `(!code) & max_val`; invert before masking so stored high
        // bits (negative `cur`) behave exactly like the scalar loop.
        let flipped = _mm256_and_si256(_mm256_xor_si256(codes, all_ones), max_u16);
        codes = _mm256_mask_mov_epi16(codes, neg, flipped);
        _mm256_storeu_si256(code.as_mut_ptr().add(base).cast::<__m256i>(), codes);
    }
    for i in chunks * 16..n {
        let mut cur = (t * o_abs[i] as f64 + K_EPS) as i32;
        if cur > max_val {
            cur = max_val;
        }
        code[i] = cur as u16;
        ipnorm += (cur as f64 + 0.5) * o_abs[i] as f64;
        if max_val > 0 && residual[i] < 0.0 {
            code[i] = (!code[i]) & (max_val as u16);
        }
    }
    ipnorm
}

/// `mask` byte -> eight 0/1 bytes, used to materialise the binary code.
static BYTE_TO_BINARY: [[u8; 8]; 256] = byte_to_binary_table();

const fn byte_to_binary_table() -> [[u8; 8]; 256] {
    let mut table = [[0u8; 8]; 256];
    let mut value = 0usize;
    while value < 256 {
        let mut bit = 0usize;
        while bit < 8 {
            table[value][bit] = ((value >> bit) & 1) as u8;
            bit += 1;
        }
        value += 1;
    }
    table
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_to_binary_table_is_lsb_first() {
        for value in 0..256usize {
            for bit in 0..8 {
                assert_eq!(
                    BYTE_TO_BINARY[value][bit],
                    ((value >> bit) & 1) as u8,
                    "value={value} bit={bit}"
                );
            }
        }
    }
}

/// Truncating `f64 -> i32` conversion with Rust's saturating `as` semantics:
/// out-of-range values clamp to `i32::MIN`/`i32::MAX` and NaN becomes 0.
#[inline]
#[target_feature(enable = "avx512f")]
unsafe fn trunc_saturate_epi32_avx512(value: __m512d) -> __m256i {
    let limit = _mm512_set1_pd(i32::MAX as f64);
    // `min_pd` returns the second operand for NaN, so NaN lanes are handled
    // explicitly first: `NaN as i32 == 0`.
    let nan = _mm512_cmp_pd_mask::<_CMP_UNORD_Q>(value, value);
    let clamped =
        _mm512_mask_mov_pd(_mm512_min_pd(value, limit), nan, _mm512_setzero_pd());
    _mm512_cvttpd_epi32(clamped)
}

/// Expand a four-lane `f64` comparison bitmask into `i32` lane masks.
#[inline]
#[target_feature(enable = "avx2")]
unsafe fn pd4_lane_mask(bits: i32) -> __m128i {
    _mm_loadu_si128(PD4_MASK[bits as usize & 0xF].as_ptr().cast::<__m128i>())
}

/// Four `i32` lanes of 0/-1 for each four-lane `f64` comparison mask.
static PD4_MASK: [[i32; 4]; 16] = pd4_mask_table();

const fn pd4_mask_table() -> [[i32; 4]; 16] {
    let mut table = [[0i32; 4]; 16];
    let mut bits = 0usize;
    while bits < 16 {
        let mut lane = 0usize;
        while lane < 4 {
            table[bits][lane] = if (bits >> lane) & 1 == 1 { -1 } else { 0 };
            lane += 1;
        }
        bits += 1;
    }
    table
}

/// Truncating `f64 -> i32` conversion with Rust's saturating `as` semantics.
#[inline]
#[target_feature(enable = "avx2")]
unsafe fn trunc_saturate_epi32_avx2(value: __m256d) -> __m128i {
    let limit = _mm256_set1_pd(i32::MAX as f64);
    let nan = _mm256_cmp_pd::<_CMP_UNORD_Q>(value, value);
    let clamped = _mm256_blendv_pd(_mm256_min_pd(value, limit), _mm256_setzero_pd(), nan);
    _mm256_cvttpd_epi32(clamped)
}

/// First pass of `best_rescale_factor_into`, AVX-512: fills the packed
/// `cur << 9 | end_level` scratch slots, advances the scalar `f64` reductions in
/// the original element order and returns the number of event slots needed.
///
/// Every per-lane expression mirrors the scalar loop (`multiply` + `add` without
/// FMA, `.ceil()` through `roundscale`, saturating casts, `cur * cur + cur` in
/// wrapping `i32`) and the two boundary corrections keep the scalar division
/// comparisons. The addends are summed one lane after another, so `numerator`
/// and `sqr_denominator` stay bit-identical to the scalar path.
#[inline]
#[target_feature(enable = "avx512f,avx512bw,avx512dq,avx512vl")]
pub(super) unsafe fn rescale_first_pass_avx512(
    o_abs: &[f32],
    t_start: f64,
    t_end: f64,
    max_level: i32,
    levels: &mut [i32],
    numerator: &mut f64,
    sqr_denominator: &mut f64,
) -> usize {
    const LEVEL_BITS: i32 = 9;
    let n = o_abs.len().min(levels.len());
    let chunks = n / 8;
    let eps = _mm512_set1_pd(K_EPS);
    let half = _mm512_set1_pd(0.5);
    let zero = _mm512_setzero_pd();
    let t_start_v = _mm512_set1_pd(t_start);
    let t_end_v = _mm512_set1_pd(t_end);
    let max_level_v = _mm256_set1_epi32(max_level);
    let one = _mm256_set1_epi32(1);
    let mut required_events = 0usize;
    let mut numerator_addends = [0.0f64; 8];
    let mut denominator_addends = [0.0f64; 8];
    let mut event_counts = [0i32; 8];
    for c in 0..chunks {
        let base = c * 8;
        let values = _mm512_cvtps_pd(_mm256_loadu_ps(o_abs.as_ptr().add(base)));
        let cur = trunc_saturate_epi32_avx512(_mm512_add_pd(
            _mm512_mul_pd(t_start_v, values),
            eps,
        ));
        // `sqr_denominator += (cur * cur + cur) as f64` and
        // `numerator += (cur as f64 + 0.5) * val as f64`, in lane order.
        let square = _mm256_add_epi32(_mm256_mullo_epi32(cur, cur), cur);
        _mm512_storeu_pd(denominator_addends.as_mut_ptr(), _mm512_cvtepi32_pd(square));
        _mm512_storeu_pd(
            numerator_addends.as_mut_ptr(),
            _mm512_mul_pd(_mm512_add_pd(_mm512_cvtepi32_pd(cur), half), values),
        );
        for lane in 0..8 {
            *sqr_denominator += denominator_addends[lane];
            *numerator += numerator_addends[lane];
        }
        // `end_level` estimate and the two exact division corrections.
        let positive = _mm512_cmp_pd_mask::<_CMP_GT_OQ>(values, zero);
        let ceil = _mm512_roundscale_pd::<{ _MM_FROUND_TO_POS_INF | _MM_FROUND_NO_EXC }>(
            _mm512_mul_pd(t_end_v, values),
        );
        let mut end = _mm256_sub_epi32(trunc_saturate_epi32_avx512(ceil), one);
        let below_max = _mm256_cmplt_epi32_mask(cur, max_level_v);
        let last =
            _mm256_mask_mov_epi32(_mm256_add_epi32(cur, one), below_max, max_level_v);
        end = _mm256_max_epi32(_mm256_min_epi32(end, last), cur);
        loop {
            let above_cur = _mm256_cmpgt_epi32_mask(end, cur) & positive;
            if above_cur == 0 {
                break;
            }
            let quotient = _mm512_div_pd(_mm512_cvtepi32_pd(end), values);
            let too_large =
                _mm512_cmp_pd_mask::<_CMP_GE_OQ>(quotient, t_end_v) & above_cur;
            if too_large == 0 {
                break;
            }
            end = _mm256_mask_sub_epi32(end, too_large, end, one);
        }
        loop {
            let below_last = _mm256_cmplt_epi32_mask(end, last) & positive;
            if below_last == 0 {
                break;
            }
            let next = _mm256_add_epi32(end, one);
            let quotient = _mm512_div_pd(_mm512_cvtepi32_pd(next), values);
            let too_small =
                _mm512_cmp_pd_mask::<_CMP_LT_OQ>(quotient, t_end_v) & below_last;
            if too_small == 0 {
                break;
            }
            end = _mm256_mask_add_epi32(end, too_small, end, one);
        }
        let shifted = _mm256_slli_epi32(cur, LEVEL_BITS);
        let packed =
            _mm256_mask_mov_epi32(shifted, positive, _mm256_or_si256(shifted, end));
        _mm256_storeu_si256(levels.as_mut_ptr().add(base).cast(), packed);
        let counts = _mm256_maskz_mov_epi32(positive, _mm256_sub_epi32(end, cur));
        _mm256_storeu_si256(event_counts.as_mut_ptr().cast(), counts);
        for &count in event_counts.iter() {
            required_events += count as usize;
        }
    }
    for idx in chunks * 8..n {
        let val = o_abs[idx];
        let cur = ((t_start * val as f64) + K_EPS) as i32;
        levels[idx] = cur << LEVEL_BITS;
        *sqr_denominator += (cur * cur + cur) as f64;
        *numerator += (cur as f64 + 0.5) * val as f64;
        if val > 0.0 {
            let last_level = if cur < max_level { max_level } else { cur + 1 };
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

/// AVX2 variant of [`rescale_first_pass_avx512`]; four elements per iteration.
#[inline]
#[target_feature(enable = "avx2")]
pub(super) unsafe fn rescale_first_pass_avx2(
    o_abs: &[f32],
    t_start: f64,
    t_end: f64,
    max_level: i32,
    levels: &mut [i32],
    numerator: &mut f64,
    sqr_denominator: &mut f64,
) -> usize {
    const LEVEL_BITS: i32 = 9;
    let n = o_abs.len().min(levels.len());
    let chunks = n / 4;
    let eps = _mm256_set1_pd(K_EPS);
    let half = _mm256_set1_pd(0.5);
    let zero = _mm256_setzero_pd();
    let t_start_v = _mm256_set1_pd(t_start);
    let t_end_v = _mm256_set1_pd(t_end);
    let max_level_v = _mm_set1_epi32(max_level);
    let one = _mm_set1_epi32(1);
    let mut required_events = 0usize;
    let mut numerator_addends = [0.0f64; 4];
    let mut denominator_addends = [0.0f64; 4];
    let mut event_counts = [0i32; 4];
    for c in 0..chunks {
        let base = c * 4;
        let values = _mm256_cvtps_pd(_mm_loadu_ps(o_abs.as_ptr().add(base)));
        let cur = trunc_saturate_epi32_avx2(_mm256_add_pd(
            _mm256_mul_pd(t_start_v, values),
            eps,
        ));
        let square = _mm_add_epi32(_mm_mullo_epi32(cur, cur), cur);
        _mm256_storeu_pd(denominator_addends.as_mut_ptr(), _mm256_cvtepi32_pd(square));
        _mm256_storeu_pd(
            numerator_addends.as_mut_ptr(),
            _mm256_mul_pd(_mm256_add_pd(_mm256_cvtepi32_pd(cur), half), values),
        );
        for lane in 0..4 {
            *sqr_denominator += denominator_addends[lane];
            *numerator += numerator_addends[lane];
        }
        let positive = _mm256_cmp_pd::<_CMP_GT_OQ>(values, zero);
        let positive_i = pd4_lane_mask(_mm256_movemask_pd(positive));
        let ceil = _mm256_round_pd::<{ _MM_FROUND_TO_POS_INF | _MM_FROUND_NO_EXC }>(
            _mm256_mul_pd(t_end_v, values),
        );
        let mut end = _mm_sub_epi32(trunc_saturate_epi32_avx2(ceil), one);
        let below_max = _mm_cmpgt_epi32(max_level_v, cur);
        let last = _mm_blendv_epi8(_mm_add_epi32(cur, one), max_level_v, below_max);
        end = _mm_max_epi32(_mm_min_epi32(end, last), cur);
        loop {
            let above_cur = _mm_and_si128(_mm_cmpgt_epi32(end, cur), positive_i);
            if _mm_movemask_epi8(above_cur) == 0 {
                break;
            }
            let quotient = _mm256_div_pd(_mm256_cvtepi32_pd(end), values);
            let ge = _mm256_cmp_pd::<_CMP_GE_OQ>(quotient, t_end_v);
            let too_large =
                _mm_and_si128(pd4_lane_mask(_mm256_movemask_pd(ge)), above_cur);
            if _mm_movemask_epi8(too_large) == 0 {
                break;
            }
            end = _mm_blendv_epi8(end, _mm_sub_epi32(end, one), too_large);
        }
        loop {
            let below_last = _mm_and_si128(_mm_cmplt_epi32(end, last), positive_i);
            if _mm_movemask_epi8(below_last) == 0 {
                break;
            }
            let next = _mm_add_epi32(end, one);
            let quotient = _mm256_div_pd(_mm256_cvtepi32_pd(next), values);
            let lt = _mm256_cmp_pd::<_CMP_LT_OQ>(quotient, t_end_v);
            let too_small =
                _mm_and_si128(pd4_lane_mask(_mm256_movemask_pd(lt)), below_last);
            if _mm_movemask_epi8(too_small) == 0 {
                break;
            }
            end = _mm_blendv_epi8(end, _mm_add_epi32(end, one), too_small);
        }
        let shifted = _mm_slli_epi32(cur, LEVEL_BITS);
        let packed = _mm_blendv_epi8(shifted, _mm_or_si128(shifted, end), positive_i);
        _mm_storeu_si128(levels.as_mut_ptr().add(base).cast(), packed);
        let counts = _mm_and_si128(_mm_sub_epi32(end, cur), positive_i);
        _mm_storeu_si128(event_counts.as_mut_ptr().cast(), counts);
        for &count in event_counts.iter() {
            required_events += count as usize;
        }
    }
    for idx in chunks * 4..n {
        let val = o_abs[idx];
        let cur = ((t_start * val as f64) + K_EPS) as i32;
        levels[idx] = cur << LEVEL_BITS;
        *sqr_denominator += (cur * cur + cur) as f64;
        *numerator += (cur as f64 + 0.5) * val as f64;
        if val > 0.0 {
            let last_level = if cur < max_level { max_level } else { cur + 1 };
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

/// Second pass of `best_rescale_factor_into`, AVX-512: generate the packed
/// event keys from the `cur << 9 | end_level` scratch slots.
///
/// The caller has reserved the exact event capacity and cleared `events`, so the
/// kernel writes straight into the spare capacity. Bulk ranges build eight keys
/// at a time with the same `level * reciprocal` / low-bits test / exact division
/// fallback as `rescale_event_key`; the single-event and short-range paths keep
/// the scalar key expression. Only exact `i32 -> f64`, `f64` multiply/divide and
/// integer bit operations are involved, so the keys are bit-identical.
#[inline]
#[target_feature(enable = "avx512f,avx512bw,avx512dq,avx512vl")]
pub(super) unsafe fn rescale_events_avx512(
    o_abs: &[f32],
    levels: &[i32],
    payload_mask: u64,
    time_mask: u64,
    events: &mut Vec<u64>,
) {
    const LEVEL_BITS: i32 = 9;
    const LEVEL_MASK: i32 = (1 << LEVEL_BITS) - 1;
    let capacity = events.capacity();
    let out = events.as_mut_ptr();
    let payload_mask_v = _mm512_set1_epi64(payload_mask as i64);
    let time_mask_v = _mm512_set1_epi64(time_mask as i64);
    let eight = _mm512_set1_epi64(8);
    let four = _mm512_set1_epi64(4);
    let lanes = _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7);
    let mut len = 0usize;
    for (idx, &val) in o_abs.iter().enumerate() {
        let cur = levels[idx] >> LEVEL_BITS;
        let end_level = levels[idx] & LEVEL_MASK;
        if end_level == cur {
            continue;
        }
        let value = val as f64;
        let dimension_key = (idx as u64) << LEVEL_BITS;
        if end_level == cur + 1 {
            let key = (end_level as f64 / value).to_bits();
            debug_assert!(len < capacity);
            out.add(len)
                .write((key & time_mask) | dimension_key | end_level as u64);
            len += 1;
            continue;
        }
        if val <= 0.0 {
            // The scalar loop skips non-positive values; `levels` already has no
            // end bits for them, so this cannot be reached. Keep the guard for
            // safety and parity with the scalar control flow.
            continue;
        }
        let reciprocal_v = _mm512_set1_pd(value.recip());
        let value_v = _mm512_set1_pd(value);
        let dimension_key_v = _mm512_set1_epi64(dimension_key as i64);
        let mut next = cur + 1;
        while end_level - next >= 7 {
            let level = _mm256_add_epi32(lanes, _mm256_set1_epi32(next));
            let level_f = _mm512_cvtepi32_pd(level);
            let approximate = _mm512_castpd_si512(_mm512_mul_pd(level_f, reciprocal_v));
            let low =
                _mm512_and_si512(_mm512_add_epi64(approximate, four), payload_mask_v);
            let use_division = _mm512_cmplt_epu64_mask(low, eight);
            let exact = _mm512_castpd_si512(_mm512_div_pd(level_f, value_v));
            let key = _mm512_mask_mov_epi64(approximate, use_division, exact);
            let packed = _mm512_or_si512(
                _mm512_and_si512(key, time_mask_v),
                _mm512_or_si512(dimension_key_v, _mm512_cvtepi32_epi64(level)),
            );
            debug_assert!(len + 8 <= capacity);
            _mm512_storeu_si512(out.add(len).cast(), packed);
            len += 8;
            next += 8;
        }
        let reciprocal = value.recip();
        while next <= end_level {
            let approximate = (next as f64 * reciprocal).to_bits();
            let key = if (approximate.wrapping_add(4) & payload_mask) < 8 {
                (next as f64 / value).to_bits()
            } else {
                approximate
            };
            debug_assert!(len < capacity);
            out.add(len)
                .write((key & time_mask) | dimension_key | next as u64);
            len += 1;
            next += 1;
        }
    }
    events.set_len(len);
}

/// AVX2 variant of [`rescale_events_avx512`]; four keys per iteration.
#[inline]
#[target_feature(enable = "avx2")]
pub(super) unsafe fn rescale_events_avx2(
    o_abs: &[f32],
    levels: &[i32],
    payload_mask: u64,
    time_mask: u64,
    events: &mut Vec<u64>,
) {
    const LEVEL_BITS: i32 = 9;
    const LEVEL_MASK: i32 = (1 << LEVEL_BITS) - 1;
    let capacity = events.capacity();
    let out = events.as_mut_ptr();
    let payload_mask_v = _mm256_set1_epi64x(payload_mask as i64);
    let time_mask_v = _mm256_set1_epi64x(time_mask as i64);
    let eight = _mm256_set1_epi64x(8);
    let four = _mm256_set1_epi64x(4);
    let lanes = _mm_setr_epi32(0, 1, 2, 3);
    let mut len = 0usize;
    for (idx, &val) in o_abs.iter().enumerate() {
        let cur = levels[idx] >> LEVEL_BITS;
        let end_level = levels[idx] & LEVEL_MASK;
        if end_level == cur {
            continue;
        }
        let value = val as f64;
        let dimension_key = (idx as u64) << LEVEL_BITS;
        if end_level == cur + 1 {
            let key = (end_level as f64 / value).to_bits();
            debug_assert!(len < capacity);
            out.add(len)
                .write((key & time_mask) | dimension_key | end_level as u64);
            len += 1;
            continue;
        }
        if val <= 0.0 {
            continue;
        }
        let reciprocal_v = _mm256_set1_pd(value.recip());
        let value_v = _mm256_set1_pd(value);
        let dimension_key_v = _mm256_set1_epi64x(dimension_key as i64);
        let mut next = cur + 1;
        while end_level - next >= 3 {
            let level = _mm_add_epi32(lanes, _mm_set1_epi32(next));
            let level_f = _mm256_cvtepi32_pd(level);
            let approximate = _mm256_castpd_si256(_mm256_mul_pd(level_f, reciprocal_v));
            let low =
                _mm256_and_si256(_mm256_add_epi64(approximate, four), payload_mask_v);
            // `low` is masked to at most 62 bits, so the signed compare is the
            // same as the unsigned `< 8` used by the scalar key expression.
            let use_division = _mm256_cmpgt_epi64(eight, low);
            let exact = _mm256_castpd_si256(_mm256_div_pd(level_f, value_v));
            let key = _mm256_blendv_epi8(approximate, exact, use_division);
            let packed = _mm256_or_si256(
                _mm256_and_si256(key, time_mask_v),
                _mm256_or_si256(dimension_key_v, _mm256_cvtepi32_epi64(level)),
            );
            debug_assert!(len + 4 <= capacity);
            _mm256_storeu_si256(out.add(len).cast(), packed);
            len += 4;
            next += 4;
        }
        let reciprocal = value.recip();
        while next <= end_level {
            let approximate = (next as f64 * reciprocal).to_bits();
            let key = if (approximate.wrapping_add(4) & payload_mask) < 8 {
                (next as f64 / value).to_bits()
            } else {
                approximate
            };
            debug_assert!(len < capacity);
            out.add(len)
                .write((key & time_mask) | dimension_key | next as u64);
            len += 1;
            next += 1;
        }
    }
    events.set_len(len);
}
