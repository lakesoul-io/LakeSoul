//! SIMD-optimized bit packing functions for RaBitQ codes
//!
//! This module provides optimized implementations for packing and unpacking
//! binary codes and extended codes. On x86_64 with AVX512, it uses SIMD
//! instructions. On other platforms (including ARM), it falls back to
//! portable scalar implementations.

#![allow(unsafe_op_in_unsafe_fn)]

use crate::rabitq::Metric;

/// Pack binary codes (1 bit per element) into bytes
///
/// # Arguments
/// * `binary_code` - Input binary code (1 byte per element, value 0 or 1)
/// * `packed` - Output buffer for packed data
/// * `dim` - Dimension (number of elements)
#[inline]
pub fn pack_binary_code(binary_code: &[u8], packed: &mut [u8], dim: usize) {
    debug_assert_eq!(binary_code.len(), dim);
    debug_assert_eq!(packed.len(), dim.div_ceil(8));

    // Runtime detection: use AVX-512 in any build, not only when the
    // compile-time target features happen to include it.
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx512f") && is_x86_feature_detected!("avx512bw") {
            unsafe {
                pack_binary_code_avx512(binary_code, packed, dim);
            }
            return;
        }
        if is_x86_feature_detected!("avx2") {
            unsafe {
                pack_binary_code_avx2(binary_code, packed, dim);
            }
            return;
        }
        if is_x86_feature_detected!("sse2") {
            unsafe {
                pack_binary_code_sse2(binary_code, packed, dim);
            }
            return;
        }
    }

    pack_binary_code_scalar(binary_code, packed, dim);
}

/// Unpack binary codes from packed bytes
///
/// # Arguments
/// * `packed` - Input packed data
/// * `binary_code` - Output buffer for unpacked binary code
/// * `dim` - Dimension (number of elements)
#[inline]
pub fn unpack_binary_code(packed: &[u8], binary_code: &mut [u8], dim: usize) {
    debug_assert_eq!(packed.len(), dim.div_ceil(8));
    debug_assert_eq!(binary_code.len(), dim);

    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx512f") && is_x86_feature_detected!("avx512bw") {
            unsafe {
                unpack_binary_code_avx512(packed, binary_code, dim);
            }
            return;
        }
        if is_x86_feature_detected!("avx2") {
            unsafe {
                unpack_binary_code_avx2(packed, binary_code, dim);
            }
            return;
        }
        if is_x86_feature_detected!("sse2") {
            unsafe {
                unpack_binary_code_sse2(packed, binary_code, dim);
            }
            return;
        }
    }

    unpack_binary_code_scalar(packed, binary_code, dim);
}

/// Pack extended codes (ex_bits per element) into bytes
///
/// # Arguments
/// * `ex_code` - Input extended code (u16 per element)
/// * `packed` - Output buffer for packed data
/// * `dim` - Dimension (number of elements)
/// * `ex_bits` - Number of bits per element (1-8)
#[inline]
pub fn pack_ex_code(ex_code: &[u16], packed: &mut [u8], dim: usize, ex_bits: u8) {
    debug_assert_eq!(ex_code.len(), dim);
    debug_assert!(ex_bits > 0 && ex_bits <= 8);

    if ex_bits == 0 {
        return;
    }

    // Check for special C++ compatible formats first
    if dim.is_multiple_of(16) {
        if ex_bits == 2 {
            pack_ex_code_2bit_cpp_compat(ex_code, packed, dim);
            return;
        } else if ex_bits == 6 {
            pack_ex_code_6bit_cpp_compat(ex_code, packed, dim);
            return;
        }
    }

    let expected_bytes = (dim * ex_bits as usize).div_ceil(8);
    debug_assert_eq!(packed.len(), expected_bytes);

    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx512f") {
            unsafe {
                pack_ex_code_avx512(ex_code, packed, dim, ex_bits);
            }
            return;
        }
    }

    pack_ex_code_scalar(ex_code, packed, dim, ex_bits);
}

/// Unpack extended codes from packed bytes
///
/// # Arguments
/// * `packed` - Input packed data
/// * `ex_code` - Output buffer for unpacked extended code
/// * `dim` - Dimension (number of elements)
/// * `ex_bits` - Number of bits per element (1-8)
#[inline]
pub fn unpack_ex_code(packed: &[u8], ex_code: &mut [u16], dim: usize, ex_bits: u8) {
    debug_assert_eq!(ex_code.len(), dim);
    debug_assert!(ex_bits <= 8);

    if ex_bits == 0 {
        ex_code.fill(0);
        return;
    }

    // Check for special C++ compatible formats first
    // These formats require specific padding (multiple of 16)
    if dim.is_multiple_of(16) {
        if ex_bits == 2 {
            unpack_ex_code_2bit_cpp_compat(packed, ex_code, dim);
            return;
        } else if ex_bits == 6 {
            unpack_ex_code_6bit_cpp_compat(packed, ex_code, dim);
            return;
        }
    }

    let expected_bytes = (dim * ex_bits as usize).div_ceil(8);
    debug_assert_eq!(packed.len(), expected_bytes);

    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx512f") {
            unsafe {
                unpack_ex_code_avx512(packed, ex_code, dim, ex_bits);
            }
            return;
        }
    }

    unpack_ex_code_scalar(packed, ex_code, dim, ex_bits);
}

/// AVX2: process 32 dimensions per iteration, producing 4 packed bytes.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn pack_binary_code_avx2(binary_code: &[u8], packed: &mut [u8], dim: usize) {
    use std::arch::x86_64::{
        __m256i, _mm256_loadu_si256, _mm256_min_epu8, _mm256_movemask_epi8,
        _mm256_set1_epi8, _mm256_slli_epi16,
    };

    let chunks = dim / 32;
    let one = _mm256_set1_epi8(1);

    for chunk in 0..chunks {
        let v =
            _mm256_loadu_si256(binary_code.as_ptr().add(chunk * 32) as *const __m256i);
        // Same bit layout as the AVX-512 path: bit k -> dimension k, then
        // reverse each byte so the packed layout is MSB-first.
        let bits = _mm256_slli_epi16::<7>(_mm256_min_epu8(v, one));
        let mask = _mm256_movemask_epi8(bits) as u32;
        let rev = reverse_bits_per_byte(mask as u64) as u32;
        packed[chunk * 4..chunk * 4 + 4].copy_from_slice(&rev.to_le_bytes());
    }

    for b in packed[chunks * 4..].iter_mut() {
        *b = 0;
    }
    for i in chunks * 32..dim {
        if binary_code[i] != 0 {
            packed[i / 8] |= 1 << (7 - (i % 8));
        }
    }
}

/// SSE2: process 16 dimensions per iteration, producing 2 packed bytes.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse2")]
unsafe fn pack_binary_code_sse2(binary_code: &[u8], packed: &mut [u8], dim: usize) {
    use std::arch::x86_64::{
        __m128i, _mm_loadu_si128, _mm_min_epu8, _mm_movemask_epi8, _mm_set1_epi8,
        _mm_slli_epi16,
    };

    let chunks = dim / 16;
    let one = _mm_set1_epi8(1);

    for chunk in 0..chunks {
        let v = _mm_loadu_si128(binary_code.as_ptr().add(chunk * 16) as *const __m128i);
        let bits = _mm_slli_epi16::<7>(_mm_min_epu8(v, one));
        let mask = _mm_movemask_epi8(bits) as u16;
        let rev = reverse_bits_per_byte(mask as u64) as u16;
        packed[chunk * 2..chunk * 2 + 2].copy_from_slice(&rev.to_le_bytes());
    }

    for b in packed[chunks * 2..].iter_mut() {
        *b = 0;
    }
    for i in chunks * 16..dim {
        if binary_code[i] != 0 {
            packed[i / 8] |= 1 << (7 - (i % 8));
        }
    }
}

const fn build_unpack_table() -> [[u8; 8]; 256] {
    let mut table = [[0u8; 8]; 256];
    let mut byte = 0usize;
    while byte < 256 {
        let mut bit = 0usize;
        while bit < 8 {
            table[byte][bit] = ((byte >> (7 - bit)) & 1) as u8;
            bit += 1;
        }
        byte += 1;
    }
    table
}

/// Byte -> eight 0/1 bytes, laid out for an AVX2 gather.
static UNPACK_TABLE: [[u8; 8]; 256] = build_unpack_table();

/// SSE2: expand two packed bytes at a time through the same 256-entry table.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse2")]
unsafe fn unpack_binary_code_sse2(packed: &[u8], binary_code: &mut [u8], dim: usize) {
    use std::arch::x86_64::{__m128i, _mm_loadl_epi64, _mm_storel_epi64};

    let chunks = dim / 16;
    for chunk in 0..chunks {
        for slot in 0..2 {
            let row = &UNPACK_TABLE[packed[chunk * 2 + slot] as usize];
            let value = _mm_loadl_epi64(row.as_ptr() as *const __m128i);
            _mm_storel_epi64(
                binary_code.as_mut_ptr().add(chunk * 16 + slot * 8) as *mut __m128i,
                value,
            );
        }
    }

    for i in chunks * 16..dim {
        binary_code[i] = if (packed[i / 8] & (1 << (7 - (i % 8)))) != 0 {
            1
        } else {
            0
        };
    }
}

/// AVX2: process 32 packed bits at a time using four 8-byte table gathers.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn unpack_binary_code_avx2(packed: &[u8], binary_code: &mut [u8], dim: usize) {
    use std::arch::x86_64::{
        __m128i, __m256i, _mm_loadu_si128, _mm256_i32gather_epi64, _mm256_storeu_si256,
    };

    let chunks = dim / 32;
    let table = UNPACK_TABLE.as_ptr() as *const i64;

    for chunk in 0..chunks {
        let mut indices = [0i32; 4];
        for (slot, index) in indices.iter_mut().enumerate() {
            *index = packed[chunk * 4 + slot] as i32 * 8;
        }
        let index = _mm_loadu_si128(indices.as_ptr() as *const __m128i);
        let expanded = _mm256_i32gather_epi64(table, index, 1);
        _mm256_storeu_si256(
            binary_code.as_mut_ptr().add(chunk * 32) as *mut __m256i,
            expanded,
        );
    }

    for i in chunks * 32..dim {
        binary_code[i] = if (packed[i / 8] & (1 << (7 - (i % 8)))) != 0 {
            1
        } else {
            0
        };
    }
}

// ============================================================================
// Scalar implementations (portable, used on ARM and as fallback)
// ============================================================================

#[inline]
fn pack_binary_code_scalar(binary_code: &[u8], packed: &mut [u8], dim: usize) {
    packed.fill(0);
    for (i, &bit) in binary_code.iter().take(dim).enumerate() {
        if bit != 0 {
            // MSB-first packing to match C++ implementation
            // bit 0 goes to MSB (position 7), bit 7 goes to LSB (position 0)
            packed[i / 8] |= 1 << (7 - (i % 8));
        }
    }
}

#[inline]
fn unpack_binary_code_scalar(packed: &[u8], binary_code: &mut [u8], dim: usize) {
    for i in 0..dim {
        // MSB-first unpacking to match C++ implementation
        // bit at position 7 (MSB) is dimension 0, bit at position 0 (LSB) is dimension 7
        binary_code[i] = if (packed[i / 8] & (1 << (7 - (i % 8)))) != 0 {
            1
        } else {
            0
        };
    }
}

#[inline]
fn pack_ex_code_scalar(ex_code: &[u16], packed: &mut [u8], dim: usize, ex_bits: u8) {
    packed.fill(0);
    let bits_per_element = ex_bits as usize;

    for (i, &code) in ex_code.iter().take(dim).enumerate() {
        let bit_offset = i * bits_per_element;
        let byte_offset = bit_offset / 8;
        let bit_in_byte = bit_offset % 8;

        let mut remaining_bits = bits_per_element;
        let mut remaining_code = code;
        let mut current_byte = byte_offset;
        let mut current_bit = bit_in_byte;

        while remaining_bits > 0 {
            let bits_in_current_byte = (8 - current_bit).min(remaining_bits);
            let mask = ((1u16 << bits_in_current_byte) - 1) as u8;
            packed[current_byte] |= ((remaining_code & mask as u16) as u8) << current_bit;

            remaining_code >>= bits_in_current_byte;
            remaining_bits -= bits_in_current_byte;
            current_byte += 1;
            current_bit = 0;
        }
    }
}

#[inline]
fn unpack_ex_code_scalar(packed: &[u8], ex_code: &mut [u16], dim: usize, ex_bits: u8) {
    let bits_per_element = ex_bits as usize;

    #[allow(clippy::needless_range_loop)]
    for i in 0..dim {
        let bit_offset = i * bits_per_element;
        let byte_offset = bit_offset / 8;
        let bit_in_byte = bit_offset % 8;

        let mut code = 0u16;
        let mut remaining_bits = bits_per_element;
        let mut current_byte = byte_offset;
        let mut current_bit = bit_in_byte;
        let mut shift = 0;

        while remaining_bits > 0 {
            let bits_in_current_byte = (8 - current_bit).min(remaining_bits);
            let mask = ((1u16 << bits_in_current_byte) - 1) as u8;
            let bits = ((packed[current_byte] >> current_bit) & mask) as u16;
            code |= bits << shift;

            shift += bits_in_current_byte;
            remaining_bits -= bits_in_current_byte;
            current_byte += 1;
            current_bit = 0;
        }

        ex_code[i] = code;
    }
}

// ============================================================================
// AVX512 implementations (x86_64 only)
// ============================================================================

/// 将 value 的低 bits 位按 LSB-first 位流写入 bit_offset 处（目标字节需已清零）
#[cfg(target_arch = "x86_64")]
#[inline]
fn write_bits_lsb(packed: &mut [u8], bit_offset: usize, value: u16, bits: usize) {
    let mut remaining_bits = bits;
    let mut remaining = value;
    let mut byte = bit_offset / 8;
    let mut bit = bit_offset % 8;

    while remaining_bits > 0 {
        let n = (8 - bit).min(remaining_bits);
        let mask = ((1u16 << n) - 1) as u8;
        packed[byte] |= ((remaining & mask as u16) as u8) << bit;
        remaining >>= n;
        remaining_bits -= n;
        byte += 1;
        bit = 0;
    }
}

/// 从 LSB-first 位流中读取 bit_offset 处的 bits 位
#[cfg(target_arch = "x86_64")]
#[inline]
fn read_bits_lsb(packed: &[u8], bit_offset: usize, bits: usize) -> u16 {
    let mut value = 0u16;
    let mut remaining_bits = bits;
    let mut byte = bit_offset / 8;
    let mut bit = bit_offset % 8;
    let mut shift = 0;

    while remaining_bits > 0 {
        let n = (8 - bit).min(remaining_bits);
        let mask = ((1u16 << n) - 1) as u8;
        value |= (((packed[byte] >> bit) & mask) as u16) << shift;
        shift += n;
        remaining_bits -= n;
        byte += 1;
        bit = 0;
    }
    value
}
// ============================================================================
// AVX512 implementations (x86_64 only)
// ============================================================================
/// 每字节内部反转位序（保持字节顺序不变）
#[cfg(target_arch = "x86_64")]
#[inline]
fn reverse_bits_per_byte(x: u64) -> u64 {
    let mut v = x;
    v = ((v & 0x5555_5555_5555_5555) << 1) | ((v >> 1) & 0x5555_5555_5555_5555);
    v = ((v & 0x3333_3333_3333_3333) << 2) | ((v >> 2) & 0x3333_3333_3333_3333);
    v = ((v & 0x0F0F_0F0F_0F0F_0F0F) << 4) | ((v >> 4) & 0x0F0F_0F0F_0F0F_0F0F);
    v
}

/// 每次处理 64 维：非零归一化为 1，左移把 LSB 抬到符号位，用 movemask 一次取 64 个位，
/// 再按字节反转位序得到 MSB-first 布局。
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
unsafe fn pack_binary_code_avx512(binary_code: &[u8], packed: &mut [u8], dim: usize) {
    use std::arch::x86_64::{
        __m512i, _mm512_loadu_si512, _mm512_min_epu8, _mm512_movepi8_mask,
        _mm512_set1_epi8, _mm512_slli_epi16,
    };

    let chunks = dim / 64;
    let one = _mm512_set1_epi8(1);

    for chunk in 0..chunks {
        let v =
            _mm512_loadu_si512(binary_code.as_ptr().add(chunk * 64) as *const __m512i);
        // 掩码的 bit k 对应第 k 维（LSB-first），目标布局是每字节 MSB-first
        let bits = _mm512_slli_epi16::<7>(_mm512_min_epu8(v, one));
        let mask: u64 = _mm512_movepi8_mask(bits);
        let rev = reverse_bits_per_byte(mask);
        packed[chunk * 8..chunk * 8 + 8].copy_from_slice(&rev.to_le_bytes());
    }

    // 余数走标量（先把尾部清零，因为下面用的是 |=）
    for b in packed[chunks * 8..].iter_mut() {
        *b = 0;
    }
    for i in chunks * 64..dim {
        if binary_code[i] != 0 {
            packed[i / 8] |= 1 << (7 - (i % 8));
        }
    }
}

/// 每次处理 64 维：8 个打包字节先按字节反转位序，再用 movm_epi8 一条指令展开成
/// 64 个 0x00/0xFF 字节，最后 &1 得到 0/1。
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
unsafe fn unpack_binary_code_avx512(packed: &[u8], binary_code: &mut [u8], dim: usize) {
    use std::arch::x86_64::{
        __m512i, _mm512_and_si512, _mm512_movm_epi8, _mm512_set1_epi8,
        _mm512_storeu_si512,
    };

    let chunks = dim / 64;
    let one = _mm512_set1_epi8(1);

    for chunk in 0..chunks {
        // 整个 8 字节块都在缓冲区范围内
        let word = u64::from_le(std::ptr::read_unaligned(
            packed.as_ptr().add(chunk * 8) as *const u64
        ));
        // 打包布局是每字节 MSB-first，反转字节内位序后 bit k 才对应第 k 维
        let bits = _mm512_movm_epi8(reverse_bits_per_byte(word));
        _mm512_storeu_si512(
            binary_code.as_mut_ptr().add(chunk * 64) as *mut __m512i,
            _mm512_and_si512(bits, one),
        );
    }

    // 余数走标量
    for i in chunks * 64..dim {
        binary_code[i] = if (packed[i / 8] & (1 << (7 - (i % 8)))) != 0 {
            1
        } else {
            0
        };
    }
}

#[target_feature(enable = "avx512f")]
unsafe fn pack_ex_code_avx512(
    ex_code: &[u16],
    packed: &mut [u8],
    dim: usize,
    ex_bits: u8,
) {
    // 专门给特定位宽优化
    match ex_bits {
        1 => pack_1bit_ex_code_avx512(ex_code, packed, dim),
        2 => pack_2bit_ex_code_avx512(ex_code, packed, dim),
        3 => pack_3bit_ex_code_avx512(ex_code, packed, dim),
        4 => pack_4bit_ex_code_avx512(ex_code, packed, dim),
        5 => pack_5bit_ex_code_avx512(ex_code, packed, dim),
        6 => pack_6bit_ex_code_avx512(ex_code, packed, dim),
        7 => pack_7bit_ex_code_avx512(ex_code, packed, dim),
        8 => {
            // 8bit是memcpy
            for (i, &code) in ex_code.iter().take(dim).enumerate() {
                packed[i] = code as u8;
            }
        }
        _ => pack_ex_code_scalar(ex_code, packed, dim, ex_bits),
    }
}

// 解包操作
#[target_feature(enable = "avx512f")]
unsafe fn unpack_ex_code_avx512(
    packed: &[u8],
    ex_code: &mut [u16],
    dim: usize,
    ex_bits: u8,
) {
    // 针对特定位宽进行优化
    match ex_bits {
        1 => unpack_1bit_ex_code_avx512(packed, ex_code, dim),
        2 => unpack_2bit_ex_code_avx512(packed, ex_code, dim),
        3 => unpack_3bit_ex_code_avx512(packed, ex_code, dim),
        4 => unpack_4bit_ex_code_avx512(packed, ex_code, dim),
        5 => unpack_5bit_ex_code_avx512(packed, ex_code, dim),
        6 => unpack_6bit_ex_code_avx512(packed, ex_code, dim),
        7 => unpack_7bit_ex_code_avx512(packed, ex_code, dim),
        8 => {
            for (i, code_out) in ex_code.iter_mut().take(dim).enumerate() {
                *code_out = packed[i] as u16;
            }
        }
        _ => unpack_ex_code_scalar(packed, ex_code, dim, ex_bits),
    }
}

// ============================================================================
// AVX512 bit-specific implementations
// ============================================================================
#[allow(clippy::explicit_counter_loop)]
#[target_feature(enable = "avx512f")]
unsafe fn pack_1bit_ex_code_avx512(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    //专门用于将 u16 数组中每个元素的 最低有效位（LSB） 提取出来，压缩成紧凑的字节流
    //要求 dim % 16 == 0
    let chunks = dim / 16;
    let remainder = dim % 16;

    //对于每个块，从 ex_code 的 offset 开始取 16 个元素
    for chunk in 0..chunks {
        let offset = chunk * 16;
        let mut code = 0u16;
        for i in 0..16 {
            //对每个元素取最低位 ex_code[...] & 1，然后左移 i 位，再按位或合并到 code 中。
            //最终 code 的 第 i 位 对应原数组第 offset + i 个元素的 LSB。
            code |= (ex_code[offset + i] & 1) << i;
        }
        //将 code 转换为小端字节序（to_le_bytes()），并复制到 packed 的对应位置（每块占 2 字节）。
        let out_offset = chunk * 2;
        packed[out_offset..out_offset + 2].copy_from_slice(&code.to_le_bytes());
    }

    // 余数处理
    if remainder > 0 {
        let region_start = chunks * 2;
        for b in packed[region_start..].iter_mut() {
            *b = 0;
        }
        let mut bit_offset = region_start * 8;
        for &code in &ex_code[chunks * 16..dim] {
            write_bits_lsb(packed, bit_offset, code & 1, 1);
            bit_offset += 1;
        }
    }
}

//这段代码的作用是将压缩存储的位数据解包成一个 u16 数组，其中每个输入位被扩展为 0 或 1 的 u16 值
#[allow(clippy::explicit_counter_loop)]
#[target_feature(enable = "avx512f")]
unsafe fn unpack_1bit_ex_code_avx512(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    let chunks = dim / 16;
    let remainder = dim % 16;

    for chunk in 0..chunks {
        let in_offset = chunk * 2;
        let code = u16::from_le_bytes([packed[in_offset], packed[in_offset + 1]]);
        let out_offset = chunk * 16;
        for i in 0..16 {
            ex_code[out_offset + i] = (code >> i) & 1;
        }
    }

    //处理余数
    if remainder > 0 {
        let mut bit_offset = chunks * 16;
        for i in 0..remainder {
            ex_code[chunks * 16 + i] = read_bits_lsb(packed, bit_offset, 1);
            bit_offset += 1;
        }
    }
}

#[target_feature(enable = "avx512f")]
unsafe fn pack_2bit_ex_code_avx512(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    // Pack 16 2-bit codes into 4 bytes (32 bits)
    let chunks = dim / 16;
    let remainder = dim % 16;

    //每个块从 ex_code[offset] 开始读 16 个值，依次将低 2 位移位并或入 cod
    for chunk in 0..chunks {
        let offset = chunk * 16;
        let mut code = 0u32;
        for i in 0..16 {
            code |= ((ex_code[offset + i] & 0x3) as u32) << (i * 2);
        }
        let out_offset = chunk * 4;
        packed[out_offset..out_offset + 4].copy_from_slice(&code.to_le_bytes());
    }

    //解决余数
    if remainder > 0 {
        let region_start = chunks * 4;
        for b in packed[region_start..].iter_mut() {
            *b = 0;
        }
        let mut bit_offset = region_start * 8;
        for &code in &ex_code[chunks * 16..dim] {
            write_bits_lsb(packed, bit_offset, code & 0x3, 2);
            bit_offset += 2;
        }
    }
}

#[target_feature(enable = "avx512f")]
unsafe fn unpack_2bit_ex_code_avx512(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    let chunks = dim / 16;
    let remainder = dim % 16;

    for chunk in 0..chunks {
        let in_offset = chunk * 4;
        let code = u32::from_le_bytes([
            packed[in_offset],
            packed[in_offset + 1],
            packed[in_offset + 2],
            packed[in_offset + 3],
        ]);
        let out_offset = chunk * 16;
        for i in 0..16 {
            ex_code[out_offset + i] = ((code >> (i * 2)) & 0x3) as u16;
        }
    }
    //处理余数
    if remainder > 0 {
        let mut bit_offset = chunks * 16 * 2;
        for i in 0..remainder {
            ex_code[chunks * 16 + i] = read_bits_lsb(packed, bit_offset, 2);
            bit_offset += 2;
        }
    }
}

// 3-7 位占位符实现
// 这些实现稍后可以使用合适的 SIMD 内联函数进行优化。
#[target_feature(enable = "avx512f")]
unsafe fn pack_3bit_ex_code_avx512(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    pack_ex_code_scalar(ex_code, packed, dim, 3);
}

#[target_feature(enable = "avx512f")]
unsafe fn unpack_3bit_ex_code_avx512(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    // 一次处理8个元素 （8 * 3 bits = 24 bits = 3bytes)
    let chunks = dim / 8;
    let remainder = dim % 8;

    for chunk in 0..chunks {
        let in_offset = chunk * 3;
        let out_offset = chunk * 8;

        //读取 3 bytes
        let b0 = packed[in_offset] as u32;
        let b1 = packed[in_offset + 1] as u32;
        let b2 = packed[in_offset + 2] as u32;

        // 组合成一个32 bit的值
        let data = b0 | (b1 << 8) | (b2 << 16);

        // 提取8个3bit的值
        ex_code[out_offset] = (data & 0x7) as u16;
        ex_code[out_offset + 1] = ((data >> 3) & 0x7) as u16;
        ex_code[out_offset + 2] = ((data >> 6) & 0x7) as u16;
        ex_code[out_offset + 3] = ((data >> 9) & 0x7) as u16;
        ex_code[out_offset + 4] = ((data >> 12) & 0x7) as u16;
        ex_code[out_offset + 5] = ((data >> 15) & 0x7) as u16;
        ex_code[out_offset + 6] = ((data >> 18) & 0x7) as u16;
        ex_code[out_offset + 7] = ((data >> 21) & 0x7) as u16;
    }

    //解决剩余的标量
    if remainder > 0 {
        let mut bit_offset = chunks * 8 * 3;
        for i in 0..remainder {
            ex_code[chunks * 8 + i] = read_bits_lsb(packed, bit_offset, 3);
            bit_offset += 3;
        }
    }
}

#[target_feature(enable = "avx512f")]
unsafe fn pack_4bit_ex_code_avx512(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    // 将2个4 bit打包出1byte
    let chunks = dim / 2;
    let remainder = dim % 2;

    for i in 0..chunks {
        let code0 = ex_code[i * 2] & 0xF;
        let code1 = ex_code[i * 2 + 1] & 0xF;
        packed[i] = (code0 as u8) | ((code1 as u8) << 4);
    }

    if remainder > 0 {
        packed[chunks] = (ex_code[chunks * 2] & 0xF) as u8;
    }
}

#[target_feature(enable = "avx512f")]
unsafe fn unpack_4bit_ex_code_avx512(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    let chunks = dim / 2;
    let remainder = dim % 2;

    for i in 0..chunks {
        ex_code[i * 2] = (packed[i] & 0xF) as u16;
        ex_code[i * 2 + 1] = (packed[i] >> 4) as u16
    }

    if remainder > 0 {
        ex_code[chunks * 2] = (packed[chunks] & 0xF) as u16;
    }
}

#[target_feature(enable = "avx512f")]
unsafe fn pack_5bit_ex_code_avx512(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    pack_ex_code_scalar(ex_code, packed, dim, 5);
}

//将每 5 个字节压缩存储的 8 个 5‑位值解包成 u16 数组
#[target_feature(enable = "avx512f")]
unsafe fn unpack_5bit_ex_code_avx512(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    // 一次处理8个元素
    //每块解包 8 个 5‑位值
    let chunks = dim / 8;
    let remainder = dim % 8;

    for chunk in 0..chunks {
        //从 packed 中读取连续的 5 个字节
        let in_offset = chunk * 5;
        let out_offset = chunk * 8;

        let b0 = packed[in_offset] as u64;
        let b1 = packed[in_offset + 1] as u64;
        let b2 = packed[in_offset + 2] as u64;
        let b3 = packed[in_offset + 3] as u64;
        let b4 = packed[in_offset + 4] as u64;

        //组合成一个64位的值
        let data = b0 | (b1 << 8) | (b2 << 16) | (b3 << 24) | (b4 << 32);

        // 提取8个5bit的值
        ex_code[out_offset] = (data & 0x1F) as u16;
        ex_code[out_offset + 1] = ((data >> 5) & 0x1F) as u16;
        ex_code[out_offset + 2] = ((data >> 10) & 0x1F) as u16;
        ex_code[out_offset + 3] = ((data >> 15) & 0x1F) as u16;
        ex_code[out_offset + 4] = ((data >> 20) & 0x1F) as u16;
        ex_code[out_offset + 5] = ((data >> 25) & 0x1F) as u16;
        ex_code[out_offset + 6] = ((data >> 30) & 0x1F) as u16;
        ex_code[out_offset + 7] = ((data >> 35) & 0x1F) as u16;
    }

    if remainder > 0 {
        let mut bit_offset = chunks * 8 * 5;
        for i in 0..remainder {
            ex_code[chunks * 8 + i] = read_bits_lsb(packed, bit_offset, 5);
            bit_offset += 5;
        }
    }
}

#[target_feature(enable = "avx512f")]
unsafe fn pack_6bit_ex_code_avx512(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    pack_ex_code_scalar(ex_code, packed, dim, 6);
}

#[target_feature(enable = "avx512f")]
unsafe fn unpack_6bit_ex_code_avx512(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    // 一次处理4个元素 (4 * 6 bits = 24bits = 3bytes)
    let chunks = dim / 4;
    let remainder = dim % 4;

    for chunk in 0..chunks {
        let in_offset = chunk * 3;
        let out_offset = chunk * 4;

        //读取3byte = 24bits 包含了4个6-bit的值
        let b0 = packed[in_offset] as u32;
        let b1 = packed[in_offset + 1] as u32;
        let b2 = packed[in_offset + 2] as u32;

        // 将这些合并成一个32位的值
        let data = b0 | (b1 << 8) | (b2 << 16);

        // 提取4个 6-bit的值
        ex_code[out_offset] = (data & 0x3F) as u16;
        ex_code[out_offset + 1] = ((data >> 6) & 0x3F) as u16;
        ex_code[out_offset + 2] = ((data >> 12) & 0x3F) as u16;
        ex_code[out_offset + 3] = ((data >> 18) & 0x3F) as u16;
    }

    // 解决剩余的
    if remainder > 0 {
        let mut bit_offset = chunks * 4 * 6;
        for i in 0..remainder {
            ex_code[chunks * 4 + i] = read_bits_lsb(packed, bit_offset, 6);
            bit_offset += 6;
        }
    }
}

#[target_feature(enable = "avx512f")]
unsafe fn pack_7bit_ex_code_avx512(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    pack_ex_code_scalar(ex_code, packed, dim, 7);
}

#[target_feature(enable = "avx512f")]
unsafe fn unpack_7bit_ex_code_avx512(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    // 一次处理8个元素
    let chunks = dim / 8;
    let remainder = dim % 8;

    for chunk in 0..chunks {
        let in_offset = chunk * 7;
        let out_offset = chunk * 8;

        // 读7bytes = 56 bits 包含了8个7bit的值
        let b0 = packed[in_offset] as u64;
        let b1 = packed[in_offset + 1] as u64;
        let b2 = packed[in_offset + 2] as u64;
        let b3 = packed[in_offset + 3] as u64;
        let b4 = packed[in_offset + 4] as u64;
        let b5 = packed[in_offset + 5] as u64;
        let b6 = packed[in_offset + 6] as u64;

        //将值合并为一个64bit的值
        let data = b0
            | (b1 << 8)
            | (b2 << 16)
            | (b3 << 24)
            | (b4 << 32)
            | (b5 << 40)
            | (b6 << 48);

        // 提取8个7位的值
        ex_code[out_offset] = (data & 0x7F) as u16;
        ex_code[out_offset + 1] = ((data >> 7) & 0x7F) as u16;
        ex_code[out_offset + 2] = ((data >> 14) & 0x7F) as u16;
        ex_code[out_offset + 3] = ((data >> 21) & 0x7F) as u16;
        ex_code[out_offset + 4] = ((data >> 28) & 0x7F) as u16;
        ex_code[out_offset + 5] = ((data >> 35) & 0x7F) as u16;
        ex_code[out_offset + 6] = ((data >> 42) & 0x7F) as u16;
        ex_code[out_offset + 7] = ((data >> 49) & 0x7F) as u16;
    }

    // 处理剩余的值
    if remainder > 0 {
        let offset = chunks * 8;
        unpack_ex_code_scalar(
            &packed[chunks * 7..],
            &mut ex_code[offset..],
            remainder,
            7,
        );
    }
}
/// SIMD-accelerated dot product: u8 vector with f32 vector
/// Converts u8 to f32 and computes dot product
#[inline]
#[allow(dead_code)]
pub fn dot_u8_f32(a: &[u8], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());

    #[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
    unsafe {
        dot_u8_f32_avx2(a, b)
    }

    #[cfg(not(all(target_arch = "x86_64", target_feature = "avx2")))]
    {
        dot_u8_f32_scalar(a, b)
    }
}

/// SIMD-accelerated dot product: u16 vector with f32 vector
/// Converts u16 to f32 and computes dot product
#[inline]
#[allow(dead_code)]
pub fn dot_u16_f32(a: &[u16], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());

    #[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
    unsafe {
        dot_u16_f32_avx2(a, b)
    }

    #[cfg(not(all(target_arch = "x86_64", target_feature = "avx2")))]
    {
        dot_u16_f32_scalar(a, b)
    }
}

#[inline]
#[allow(dead_code)]
fn dot_u8_f32_scalar(a: &[u8], b: &[f32]) -> f32 {
    a.iter().zip(b.iter()).map(|(&x, &y)| (x as f32) * y).sum()
}

#[inline]
#[allow(dead_code)]
fn dot_u16_f32_scalar(a: &[u16], b: &[f32]) -> f32 {
    a.iter().zip(b.iter()).map(|(&x, &y)| (x as f32) * y).sum()
}

#[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
#[target_feature(enable = "avx2")]
unsafe fn dot_u8_f32_avx2(a: &[u8], b: &[f32]) -> f32 {
    unsafe {
        #[cfg(target_arch = "x86_64")]
        use std::arch::x86_64::*;

        let len = a.len();
        let chunks = len / 8;
        let remainder = len % 8;

        let mut sum = _mm256_setzero_ps();

        for i in 0..chunks {
            let offset = i * 8;

            // Load 8 u8 values
            let a_u8 = _mm_loadl_epi64(a.as_ptr().add(offset) as *const __m128i);
            // Convert u8 to u32
            let a_u32 = _mm256_cvtepu8_epi32(a_u8);
            // Convert u32 to f32
            let a_f32 = _mm256_cvtepi32_ps(a_u32);

            // Load 8 f32 values
            let b_f32 = _mm256_loadu_ps(b.as_ptr().add(offset));

            // Multiply and accumulate
            sum = _mm256_fmadd_ps(a_f32, b_f32, sum);
        }

        // Horizontal sum
        let mut result = 0.0f32;
        let sum_arr: [f32; 8] = std::mem::transmute(sum);
        for &val in &sum_arr {
            result += val;
        }

        // Handle remainder
        let offset = chunks * 8;
        for i in 0..remainder {
            result += (a[offset + i] as f32) * b[offset + i];
        }

        result
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
#[target_feature(enable = "avx2")]
#[allow(dead_code)]
unsafe fn dot_u16_f32_avx2(a: &[u16], b: &[f32]) -> f32 {
    unsafe {
        #[cfg(target_arch = "x86_64")]
        use std::arch::x86_64::*;

        let len = a.len();
        let chunks = len / 8;
        let remainder = len % 8;

        let mut sum = _mm256_setzero_ps();

        for i in 0..chunks {
            let offset = i * 8;

            // Load 8 u16 values
            let a_u16 = _mm_loadu_si128(a.as_ptr().add(offset) as *const __m128i);
            // Convert u16 to u32
            let a_u32 = _mm256_cvtepu16_epi32(a_u16);
            // Convert u32 to f32
            let a_f32 = _mm256_cvtepi32_ps(a_u32);

            // Load 8 f32 values
            let b_f32 = _mm256_loadu_ps(b.as_ptr().add(offset));

            // Multiply and accumulate
            sum = _mm256_fmadd_ps(a_f32, b_f32, sum);
        }

        // Horizontal sum
        let mut result = 0.0f32;
        let sum_arr: [f32; 8] = std::mem::transmute(sum);
        for &val in &sum_arr {
            result += val;
        }

        // Handle remainder
        let offset = chunks * 8;
        for i in 0..remainder {
            result += (a[offset + i] as f32) * b[offset + i];
        }

        result
    }
}

// ============================================================================
// FastScan: Batch processing with lookup tables for high-performance search
// ============================================================================

/// Batch size for FastScan (process 32 vectors at once)
pub const FASTSCAN_BATCH_SIZE: usize = 32;

/// Position lookup table for 4-bit codes (all combinations of 4 bits)
const KPOS: [usize; 16] = [3, 3, 2, 3, 1, 3, 2, 3, 0, 3, 2, 3, 1, 3, 2, 3];

/// Permutation for code packing
const KPERM0: [usize; 16] = [0, 8, 1, 9, 2, 10, 3, 11, 4, 12, 5, 13, 6, 14, 7, 15];

const KPERM0_INVERSE: [usize; 16] = {
    let mut inverse = [0; 16];
    let mut slot = 0;
    while slot < KPERM0.len() {
        inverse[KPERM0[slot]] = slot;
        slot += 1;
    }
    inverse
};

/// Extract the binary code for one lane from a packed FastScan batch.
/// Both nibbles use the same lane permutation in separate half-columns.
pub(crate) fn unpack_fastscan_lane(
    packed_codes: &[u8],
    lane: usize,
    dim_bytes: usize,
    binary_code: &mut [u8],
) {
    assert!(lane < FASTSCAN_BATCH_SIZE);
    assert_eq!(binary_code.len(), dim_bytes * 8);
    assert_eq!(packed_codes.len(), dim_bytes * FASTSCAN_BATCH_SIZE);
    let half = KPERM0.len();
    let slot = KPERM0_INVERSE[lane % half];
    let shift = 4 * (lane / half);
    for (column, bits) in packed_codes
        .chunks_exact(FASTSCAN_BATCH_SIZE)
        .zip(binary_code.chunks_exact_mut(8))
    {
        let high = (column[slot] >> shift) & 15;
        let low = (column[slot + half] >> shift) & 15;
        let byte = (high << 4) | low;
        for (bit, output) in bits.iter_mut().enumerate() {
            *output = (byte >> (7 - bit)) & 1;
        }
    }
}

/// Get the position of the lowest set bit (LOWBIT macro from C++)
#[inline]
fn lowbit(x: usize) -> usize {
    x & (!x + 1)
}

/// Pack lookup table for fast distance estimation
/// For each 4 dimensions, precompute 16 possible values (2^4 combinations)
/// This avoids multiplication during search
///
/// The LUT is stored as i8 values for SIMD shuffle operations
///
/// # Arguments
/// * `query` - Rotated query vector (scaled appropriately)
/// * `lut` - Output lookup table as i8 (size: dim/4 * 16)
#[allow(dead_code)]
pub fn pack_lut_i8(query: &[f32], lut: &mut [i8]) {
    assert!(
        query.len().is_multiple_of(4),
        "Query dimension must be multiple of 4"
    );
    let num_codebook = query.len() / 4;
    assert_eq!(
        lut.len(),
        num_codebook * 16,
        "LUT size must be num_codebook * 16"
    );

    for i in 0..num_codebook {
        let q_offset = i * 4;
        let lut_offset = i * 16;

        // Keep the intermediate values in a stack f32 array: reading the i8
        // back at every step adds a store->load stall and an extra conversion.
        let mut sums = [0f32; 16];
        lut[lut_offset] = 0;
        for j in 1..16 {
            let prev_idx = j - lowbit(j);
            // Same result as `sum.round() as i8`, but trunc(x ± 0.5) lowers to
            // a single ROUNDSS instead of LLVM's expanded round-away-from-zero.
            let raw = sums[prev_idx] + query[q_offset + KPOS[j]];
            let v = (raw + 0.5f32.copysign(raw)).trunc().clamp(-128.0, 127.0);
            sums[j] = v;
            lut[lut_offset + j] = v as i8;
        }
    }
}

/// Pack lookup table as f32 (for non-SIMD paths)
pub fn pack_lut_f32(query: &[f32], lut: &mut [f32]) {
    assert!(
        query.len().is_multiple_of(4),
        "Query dimension must be multiple of 4"
    );
    let num_codebook = query.len() / 4;
    assert_eq!(
        lut.len(),
        num_codebook * 16,
        "LUT size must be num_codebook * 16"
    );

    for i in 0..num_codebook {
        let q_offset = i * 4;
        let lut_offset = i * 16;

        lut[lut_offset] = 0.0;
        for j in 1..16 {
            let prev_idx = j - lowbit(j);
            lut[lut_offset + j] = lut[lut_offset + prev_idx] + query[q_offset + KPOS[j]];
        }
    }
}

/// Reverse the bit order within a 4-bit pattern
///
/// Converts LSB-first to MSB-first for FastScan compatibility.
/// Example: 0b0001 (LSB=1) -> 0b1000 (MSB=1)
///          0b0110 (LSB=0,1,1) -> 0b0110 (symmetric)
#[inline]
#[allow(dead_code)]
fn reverse_4bit_pattern(pattern: u8) -> u8 {
    ((pattern & 0x01) << 3)
        | ((pattern & 0x02) << 1)
        | ((pattern & 0x04) >> 1)
        | ((pattern & 0x08) >> 3)
}

/// Pack binary codes into FastScan batch format
/// Reorganizes 32 vectors' codes for SIMD-friendly access pattern
///
/// # Arguments
/// * `codes` - Input codes (num_vectors * dim, where dim is in bytes)
/// * `num_vectors` - Number of vectors (will be rounded up to multiple of 32)
/// * `dim_bytes` - Dimension in bytes (each byte holds codes for 8 dimensions)
/// * `packed` - Output packed data
pub fn pack_codes(codes: &[u8], num_vectors: usize, dim_bytes: usize, packed: &mut [u8]) {
    let num_batches = num_vectors.div_ceil(FASTSCAN_BATCH_SIZE);
    let expected_size = num_batches * FASTSCAN_BATCH_SIZE * dim_bytes;
    assert!(packed.len() >= expected_size, "Packed buffer too small");

    let mut packed_offset = 0;

    for batch_idx in 0..num_batches {
        let batch_start = batch_idx * FASTSCAN_BATCH_SIZE;
        let batch_end = std::cmp::min(batch_start + FASTSCAN_BATCH_SIZE, num_vectors);

        // Process each byte column
        for col in 0..dim_bytes {
            let mut col_data = [0u8; FASTSCAN_BATCH_SIZE];

            // Extract column from all vectors in this batch
            for (i, vec_idx) in (batch_start..batch_end).enumerate() {
                col_data[i] = codes[vec_idx * dim_bytes + col];
            }

            // Split into upper and lower 4 bits
            let mut col_0 = [0u8; FASTSCAN_BATCH_SIZE]; // upper 4 bits
            let mut col_1 = [0u8; FASTSCAN_BATCH_SIZE]; // lower 4 bits

            for j in 0..FASTSCAN_BATCH_SIZE {
                col_0[j] = col_data[j] >> 4;
                col_1[j] = col_data[j] & 15;
            }

            // Pack according to KPERM0 permutation
            for j in 0..16 {
                let val0 = col_0[KPERM0[j]] | (col_0[KPERM0[j] + 16] << 4);
                let val1 = col_1[KPERM0[j]] | (col_1[KPERM0[j] + 16] << 4);
                packed[packed_offset + j] = val0;
                packed[packed_offset + j + 16] = val1;
            }

            packed_offset += 32;
        }
    }
}

/// Unpack a single vector's binary code from FastScan batch layout
/// Reverses the pack_codes operation for one vector
///
/// # Arguments
/// * `packed_codes` - Packed binary codes for a batch (padded_dim * 32 / 8 bytes)
/// * `vec_idx` - Index of vector within batch (0-31)
/// * `dim_bytes` - Number of bytes per vector (padded_dim / 8)
/// * `binary_code` - Output buffer for unpacked binary code (padded_dim elements, each 0 or 1)
#[allow(dead_code)]
pub fn unpack_single_vector(
    packed_codes: &[u8],
    vec_idx: usize,
    dim_bytes: usize,
    binary_code: &mut [u8],
) {
    assert!(vec_idx < FASTSCAN_BATCH_SIZE);
    assert_eq!(binary_code.len(), dim_bytes * 8);
    assert_eq!(packed_codes.len(), dim_bytes * FASTSCAN_BATCH_SIZE);

    // Reverse KPERM0 permutation to find original position
    let mut kperm0_inv = [0usize; FASTSCAN_BATCH_SIZE];
    for (i, &perm_val) in KPERM0.iter().enumerate() {
        kperm0_inv[perm_val] = i;
        kperm0_inv[perm_val + 16] = i + 16;
    }

    let mut packed_offset = 0;

    for col in 0..dim_bytes {
        // Extract the packed data for this column
        let mut col_0 = [0u8; FASTSCAN_BATCH_SIZE]; // upper 4 bits
        let mut col_1 = [0u8; FASTSCAN_BATCH_SIZE]; // lower 4 bits

        // Unpack according to KPERM0 permutation
        for j in 0..16 {
            let val0 = packed_codes[packed_offset + j];
            let val1 = packed_codes[packed_offset + j + 16];

            col_0[KPERM0[j]] = val0 & 15;
            col_0[KPERM0[j] + 16] = val0 >> 4;
            col_1[KPERM0[j]] = val1 & 15;
            col_1[KPERM0[j] + 16] = val1 >> 4;
        }

        // Combine upper and lower 4 bits
        let byte_val = (col_0[vec_idx] << 4) | col_1[vec_idx];

        // Unpack bits into binary_code (each element is 0 or 1)
        for bit in 0..8 {
            binary_code[col * 8 + bit] = (byte_val >> (7 - bit)) & 1;
        }

        packed_offset += 32;
    }
}

/// Accumulate distances for a batch of 32 vectors using FastScan
/// Uses pre-computed lookup table (LUT) and SIMD shuffle for fast distance estimation
/// Automatically dispatches to AVX-512, AVX2, or scalar implementation based on CPU features
///
/// # Arguments
/// * `packed_codes` - Packed binary codes for 32 vectors
/// * `lut` - Pre-computed lookup table (as i8)
/// * `dim` - Dimension (must be multiple of 16 for SIMD)
/// * `results` - Output distances for 32 vectors
#[inline]
pub fn accumulate_batch_avx2(
    packed_codes: &[u8],
    lut: &[i8],
    dim: usize,
    results: &mut [u16; FASTSCAN_BATCH_SIZE],
) {
    assert!(
        dim.is_multiple_of(16),
        "Dimension must be multiple of 16 for SIMD"
    );

    #[cfg(target_arch = "x86_64")]
    {
        // Runtime CPU feature detection with fallback chain: AVX-512 -> AVX2 -> Scalar
        {
            if is_x86_feature_detected!("avx512f") && is_x86_feature_detected!("avx512bw")
            {
                // Log once per process to avoid spam
                use std::sync::Once;
                static LOG_ONCE: Once = Once::new();
                LOG_ONCE.call_once(|| {
                    eprintln!("[FastScan] Using AVX-512 optimized path");
                });
                unsafe {
                    return accumulate_batch_avx512_impl(packed_codes, lut, dim, results);
                }
            }
        }

        if is_x86_feature_detected!("avx2") {
            use std::sync::Once;
            static LOG_ONCE_AVX2: Once = Once::new();
            LOG_ONCE_AVX2.call_once(|| {
                eprintln!("[FastScan] Using AVX2 optimized path (with prefetch)");
            });
            unsafe {
                return accumulate_batch_avx2_impl(packed_codes, lut, dim, results);
            }
        }
    }

    // Fallback to scalar implementation
    accumulate_batch_scalar(packed_codes, lut, dim, results);
}

/// Bitmask of the batch slots whose lower bound can still enter a top-k with
/// the given k-th distance.
///
/// A slot is kept when `lower_bound < distk`; non-finite bounds are always
/// kept because [`crate::rabitq::fastscan_kernel::sanitize_lower_bound`] may
/// still turn them into a competitive distance (pruning them by the raw
/// comparison would change the result set).
pub fn lower_bound_mask(lower_bounds: &[f32; FASTSCAN_BATCH_SIZE], distk: f32) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if is_x86_feature_detected!("avx2") {
        return unsafe { lower_bound_mask_avx2(lower_bounds, distk) };
    }
    lower_bound_mask_scalar(lower_bounds, distk)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn lower_bound_mask_avx2(
    lower_bounds: &[f32; FASTSCAN_BATCH_SIZE],
    distk: f32,
) -> u32 {
    unsafe {
        use std::arch::x86_64::*;

        let distk_v = _mm256_set1_ps(distk);
        let inf = _mm256_set1_ps(f32::INFINITY);
        let sign_mask = _mm256_set1_ps(-0.0);
        let mut mask = 0u32;
        for quarter in 0..4 {
            let v = _mm256_loadu_ps(lower_bounds.as_ptr().add(quarter * 8));
            let lt = _mm256_cmp_ps(v, distk_v, _CMP_LT_OQ);
            let abs_v = _mm256_andnot_ps(sign_mask, v);
            let non_finite = _mm256_or_ps(
                _mm256_cmp_ps(abs_v, inf, _CMP_GE_OQ),
                _mm256_cmp_ps(v, v, _CMP_UNORD_Q),
            );
            let keep = _mm256_or_ps(lt, non_finite);
            mask |= (_mm256_movemask_ps(keep) as u32) << (quarter * 8);
        }
        mask
    }
}

fn lower_bound_mask_scalar(lower_bounds: &[f32; FASTSCAN_BATCH_SIZE], distk: f32) -> u32 {
    let mut mask = 0u32;
    for (i, &bound) in lower_bounds.iter().enumerate() {
        if bound < distk || !bound.is_finite() {
            mask |= 1 << i;
        }
    }
    mask
}

/// Non-finite lower bounds are repaired according to the metric before the
/// comparison: L2 treats them as 0, InnerProduct uses the caller-provided
/// fallback. Finite values compare unchanged.
#[inline]
fn sanitized_lower_bound_mask_32_scalar(
    lower_bounds: &[f32; FASTSCAN_BATCH_SIZE],
    threshold: f32,
    metric: Metric,
    fallback: f32,
) -> u32 {
    let mut mask = 0u32;
    for (i, &value) in lower_bounds.iter().enumerate() {
        let sanitized = if value.is_finite() {
            value
        } else {
            match metric {
                Metric::L2 => 0.0,
                Metric::InnerProduct => fallback,
            }
        };
        if sanitized < threshold {
            mask |= 1u32 << i;
        }
    }
    mask
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
unsafe fn sanitized_lower_bound_mask_32_avx512(
    lower_bounds: &[f32; FASTSCAN_BATCH_SIZE],
    threshold: f32,
    metric: Metric,
    fallback: f32,
) -> u32 {
    use std::arch::x86_64::*;
    let repair = _mm512_set1_ps(match metric {
        Metric::L2 => 0.0,
        Metric::InnerProduct => fallback,
    });
    let limit = _mm512_set1_ps(threshold);
    let exponent = _mm512_set1_epi32(0x7f80_0000);
    let mut mask = 0u32;
    for group in 0..2 {
        let values = _mm512_loadu_ps(lower_bounds.as_ptr().add(group * 16));
        let bits = _mm512_castps_si512(values);
        let nonfinite =
            _mm512_cmpeq_epi32_mask(_mm512_and_si512(bits, exponent), exponent);
        let sanitized = _mm512_mask_mov_ps(values, nonfinite, repair);
        mask |=
            (_mm512_cmp_ps_mask::<_CMP_LT_OQ>(sanitized, limit) as u32) << (group * 16);
    }
    mask
}

/// Fused non-finite repair and threshold comparison using AVX-512 when
/// available; scalar otherwise.
#[inline]
pub fn sanitized_lower_bound_mask_32(
    lower_bounds: &[f32; FASTSCAN_BATCH_SIZE],
    threshold: f32,
    metric: Metric,
    fallback: f32,
) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx512f") {
            // SAFETY: runtime detection covers all AVX-512 instructions used.
            return unsafe {
                sanitized_lower_bound_mask_32_avx512(
                    lower_bounds,
                    threshold,
                    metric,
                    fallback,
                )
            };
        }
    }
    sanitized_lower_bound_mask_32_scalar(lower_bounds, threshold, metric, fallback)
}

/// Dimension-gated mask path: the AVX-512 kernel is only used for the compact
/// HACC LUT scan range, matching the profiling-based crossover.
#[inline]
pub fn sanitized_lower_bound_mask_32_for_dim(
    lower_bounds: &[f32; FASTSCAN_BATCH_SIZE],
    threshold: f32,
    metric: Metric,
    fallback: f32,
    padded_dim: usize,
) -> u32 {
    if (192..=256).contains(&padded_dim) {
        return sanitized_lower_bound_mask_32(lower_bounds, threshold, metric, fallback);
    }
    sanitized_lower_bound_mask_32_scalar(lower_bounds, threshold, metric, fallback)
}

/// 使用 int32 累加器的高精度 accumulate_batch 版本
/// 此版本可防止高维数据（维度 > 2048）溢出
/// 并以略微降低的性能为代价，提供更高的精度。
pub fn accumulate_batch_highacc_avx2(
    packed_codes: &[u8],
    lut_low8: &[u8],  // LUT值的低8位
    lut_high8: &[u8], // LUT值的高8位
    dim: usize,
    results: &mut [i32; FASTSCAN_BATCH_SIZE],
) {
    assert!(
        dim.is_multiple_of(16),
        "Dimension must be multiple of 16 for SIMD"
    );

    #[cfg(target_arch = "x86_64")]
    {
        // 运行时CPU特征检测
        {
            if dim > 0
                && dim <= 1024
                && is_x86_feature_detected!("avx512f")
                && is_x86_feature_detected!("avx512bw")
                && is_x86_feature_detected!("avx512vbmi")
                && is_x86_feature_detected!("avx512vnni")
            {
                // SAFETY: the dispatch checks every required feature; the
                // kernel validates dimensions and all three input lengths.
                return unsafe {
                    accumulate_batch_highacc_vnni(
                        packed_codes,
                        lut_low8,
                        lut_high8,
                        dim,
                        results,
                    )
                };
            }
            if is_x86_feature_detected!("avx512f") && is_x86_feature_detected!("avx512bw")
            {
                unsafe {
                    return accumulate_batch_highacc_avx512_impl(
                        packed_codes,
                        lut_low8,
                        lut_high8,
                        dim,
                        results,
                    );
                }
            }
        }

        if is_x86_feature_detected!("avx2") {
            unsafe {
                return accumulate_batch_highacc_avx2_impl(
                    packed_codes,
                    lut_low8,
                    lut_high8,
                    dim,
                    results,
                );
            }
        }
    }

    // 最终用scalar兜底
    accumulate_batch_highacc_scalar(packed_codes, lut_low8, lut_high8, dim, results);
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn accumulate_batch_avx2_impl(
    packed_codes: &[u8],
    lut: &[i8],
    dim: usize,
    results: &mut [u16; FASTSCAN_BATCH_SIZE],
) {
    use std::arch::x86_64::*;

    let code_length = dim << 2; // dim * 4
    let low_mask = _mm256_set1_epi8(0x0f);

    let mut accu0 = _mm256_setzero_si256();
    let mut accu1 = _mm256_setzero_si256();
    let mut accu2 = _mm256_setzero_si256();
    let mut accu3 = _mm256_setzero_si256();

    // 一次处理64个字节
    //让 CPU 硬件预取器自动处理内存预取。
    let mut i = 0;
    while i + 63 < code_length {
        // 第一个32字节
        let c = _mm256_loadu_si256(packed_codes.as_ptr().add(i) as *const __m256i);
        let lut_val = _mm256_loadu_si256(lut.as_ptr().add(i) as *const __m256i);
        let lo = _mm256_and_si256(c, low_mask);
        let hi = _mm256_and_si256(_mm256_srli_epi16(c, 4), low_mask);

        //取数
        let res_lo = _mm256_shuffle_epi8(lut_val, lo);
        let res_hi = _mm256_shuffle_epi8(lut_val, hi);

        //累加
        accu0 = _mm256_add_epi16(accu0, res_lo);
        accu1 = _mm256_add_epi16(accu1, _mm256_srli_epi16(res_lo, 8));
        accu2 = _mm256_add_epi16(accu2, res_hi);
        accu3 = _mm256_add_epi16(accu3, _mm256_srli_epi16(res_hi, 8));

        // 第二个32字节
        let c = _mm256_loadu_si256(packed_codes.as_ptr().add(i + 32) as *const __m256i);
        let lut_val = _mm256_loadu_si256(lut.as_ptr().add(i + 32) as *const __m256i);
        let lo = _mm256_and_si256(c, low_mask);
        let hi = _mm256_and_si256(_mm256_srli_epi16(c, 4), low_mask);

        let res_lo = _mm256_shuffle_epi8(lut_val, lo);
        let res_hi = _mm256_shuffle_epi8(lut_val, hi);

        accu0 = _mm256_add_epi16(accu0, res_lo);
        accu1 = _mm256_add_epi16(accu1, _mm256_srli_epi16(res_lo, 8));
        accu2 = _mm256_add_epi16(accu2, res_hi);
        accu3 = _mm256_add_epi16(accu3, _mm256_srli_epi16(res_hi, 8));

        i += 64;
    }

    // 处理剩余的字节
    while i < code_length {
        let c = _mm256_loadu_si256(packed_codes.as_ptr().add(i) as *const __m256i);
        let lut_val = _mm256_loadu_si256(lut.as_ptr().add(i) as *const __m256i);
        let lo = _mm256_and_si256(c, low_mask);
        let hi = _mm256_and_si256(_mm256_srli_epi16(c, 4), low_mask);

        let res_lo = _mm256_shuffle_epi8(lut_val, lo);
        let res_hi = _mm256_shuffle_epi8(lut_val, hi);

        accu0 = _mm256_add_epi16(accu0, res_lo);
        accu1 = _mm256_add_epi16(accu1, _mm256_srli_epi16(res_lo, 8));
        accu2 = _mm256_add_epi16(accu2, res_hi);
        accu3 = _mm256_add_epi16(accu3, _mm256_srli_epi16(res_hi, 8));

        i += 32;
    }

    // 移除高8位对accu0 和 accu2的影响
    accu0 = _mm256_sub_epi16(accu0, _mm256_slli_epi16(accu1, 8));
    accu2 = _mm256_sub_epi16(accu2, _mm256_slli_epi16(accu3, 8));

    //对0-15的最终融合
    //accu0/accu1 的高 128 位保存同一批向量的另一半码本（其高半部分是 +16 的向量），
    //因此分别把低 128 位与高 128 位相加，得到向量 0-7 与 8-15 的完整结果。
    let dis0 = _mm256_add_epi16(
        _mm256_permute2f128_si256(accu0, accu1, 0x21),
        _mm256_permute2f128_si256(accu0, accu1, 0x30),
    );
    _mm256_storeu_si256(results.as_mut_ptr() as *mut __m256i, dis0);

    // 最终的融合对于向量16-31
    let dis1 = _mm256_add_epi16(
        _mm256_permute2f128_si256(accu2, accu3, 0x21),
        _mm256_permute2f128_si256(accu2, accu3, 0x30),
    );
    _mm256_storeu_si256(results.as_mut_ptr().add(16) as *mut __m256i, dis1);
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn accumulate_batch_highacc_avx2_impl(
    packed_codes: &[u8],
    lut_low8: &[u8],
    lut_high8: &[u8],
    dim: usize,
    results: &mut [i32; FASTSCAN_BATCH_SIZE],
) {
    use std::arch::x86_64::*;

    // Accumulate both byte planes while loading the packed codes once. The
    // previous implementation called the regular kernel twice, which doubled
    // code/LUT traffic and prevented the compiler from sharing the nibble
    // extraction work.
    const CHUNK_DIM: usize = 1024;
    results.fill(0);

    let mut col = 0;
    while col < dim / 8 {
        let chunk_cols = (dim / 8 - col).min(CHUNK_DIM / 8);
        let byte_off = col * 32;
        let chunk_bytes = chunk_cols * 32;

        let codes = &packed_codes[byte_off..byte_off + chunk_bytes];
        let low = &lut_low8[byte_off..byte_off + chunk_bytes];
        let high = &lut_high8[byte_off..byte_off + chunk_bytes];
        let mut low0 = _mm256_setzero_si256();
        let mut low1 = _mm256_setzero_si256();
        let mut low2 = _mm256_setzero_si256();
        let mut low3 = _mm256_setzero_si256();
        let mut high0 = _mm256_setzero_si256();
        let mut high1 = _mm256_setzero_si256();
        let mut high2 = _mm256_setzero_si256();
        let mut high3 = _mm256_setzero_si256();
        let low_mask = _mm256_set1_epi8(0x0f);

        macro_rules! accumulate_plane {
            ($lut:expr, $base:expr, $lo:expr, $hi:expr, $a0:ident, $a1:ident, $a2:ident, $a3:ident) => {{
                let lut = _mm256_loadu_si256($lut.as_ptr().add($base) as *const __m256i);
                let res_lo = _mm256_shuffle_epi8(lut, $lo);
                let res_hi = _mm256_shuffle_epi8(lut, $hi);
                $a0 = _mm256_add_epi16($a0, res_lo);
                $a1 = _mm256_add_epi16($a1, _mm256_srli_epi16(res_lo, 8));
                $a2 = _mm256_add_epi16($a2, res_hi);
                $a3 = _mm256_add_epi16($a3, _mm256_srli_epi16(res_hi, 8));
            }};
        }

        for i in (0..chunk_bytes).step_by(64) {
            let c0 = _mm256_loadu_si256(codes.as_ptr().add(i) as *const __m256i);
            let lo0 = _mm256_and_si256(c0, low_mask);
            let hi0 = _mm256_and_si256(_mm256_srli_epi16(c0, 4), low_mask);
            let c1 = _mm256_loadu_si256(codes.as_ptr().add(i + 32) as *const __m256i);
            let lo1 = _mm256_and_si256(c1, low_mask);
            let hi1 = _mm256_and_si256(_mm256_srli_epi16(c1, 4), low_mask);
            accumulate_plane!(low, i, lo0, hi0, low0, low1, low2, low3);
            accumulate_plane!(low, i + 32, lo1, hi1, low0, low1, low2, low3);
            accumulate_plane!(high, i, lo0, hi0, high0, high1, high2, high3);
            accumulate_plane!(high, i + 32, lo1, hi1, high0, high1, high2, high3);
        }

        low0 = _mm256_sub_epi16(low0, _mm256_slli_epi16(low1, 8));
        low2 = _mm256_sub_epi16(low2, _mm256_slli_epi16(low3, 8));
        high0 = _mm256_sub_epi16(high0, _mm256_slli_epi16(high1, 8));
        high2 = _mm256_sub_epi16(high2, _mm256_slli_epi16(high3, 8));
        let low_dis0 = _mm256_add_epi16(
            _mm256_permute2f128_si256(low0, low1, 0x21),
            _mm256_blend_epi32(low0, low1, 0xF0),
        );
        let low_dis1 = _mm256_add_epi16(
            _mm256_permute2f128_si256(low2, low3, 0x21),
            _mm256_blend_epi32(low2, low3, 0xF0),
        );
        let high_dis0 = _mm256_add_epi16(
            _mm256_permute2f128_si256(high0, high1, 0x21),
            _mm256_blend_epi32(high0, high1, 0xF0),
        );
        let high_dis1 = _mm256_add_epi16(
            _mm256_permute2f128_si256(high2, high3, 0x21),
            _mm256_blend_epi32(high2, high3, 0xF0),
        );
        let low_lo = _mm256_cvtepu16_epi32(_mm256_castsi256_si128(low_dis0));
        let low_hi = _mm256_cvtepu16_epi32(_mm256_extracti128_si256(low_dis0, 1));
        let low_lo2 = _mm256_cvtepu16_epi32(_mm256_castsi256_si128(low_dis1));
        let low_hi2 = _mm256_cvtepu16_epi32(_mm256_extracti128_si256(low_dis1, 1));
        let high_lo = _mm256_cvtepu16_epi32(_mm256_castsi256_si128(high_dis0));
        let high_hi = _mm256_cvtepu16_epi32(_mm256_extracti128_si256(high_dis0, 1));
        let high_lo2 = _mm256_cvtepu16_epi32(_mm256_castsi256_si128(high_dis1));
        let high_hi2 = _mm256_cvtepu16_epi32(_mm256_extracti128_si256(high_dis1, 1));
        let outputs = [
            _mm256_add_epi32(low_lo, _mm256_slli_epi32(high_lo, 8)),
            _mm256_add_epi32(low_hi, _mm256_slli_epi32(high_hi, 8)),
            _mm256_add_epi32(low_lo2, _mm256_slli_epi32(high_lo2, 8)),
            _mm256_add_epi32(low_hi2, _mm256_slli_epi32(high_hi2, 8)),
        ];
        for (offset, output) in [0usize, 8, 16, 24].into_iter().zip(outputs) {
            let previous =
                _mm256_loadu_si256(results.as_ptr().add(offset) as *const __m256i);
            _mm256_storeu_si256(
                results.as_mut_ptr().add(offset) as *mut __m256i,
                _mm256_add_epi32(previous, output),
            );
        }
        col += chunk_cols;
    }

    // HACC stores the LUT as unsigned uint16 entries, matching RaBitQLib.
    // No signed-center bias is removed here; the lower-bound correction is
    // applied later through `sum_vl_lut`.
}

/// AVX-512 指令集实现的 accumulate_batch 函数
/// 每次迭代处理 64 字节（吞吐量是 AVX2 的两倍）
/// 需要 AVX-512F 和 AVX-512BW CPU 特性
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f", enable = "avx512bw")]
unsafe fn accumulate_batch_avx512_impl(
    packed_codes: &[u8],
    lut: &[i8],
    dim: usize,
    results: &mut [u16; FASTSCAN_BATCH_SIZE],
) {
    use std::arch::x86_64::*;

    //每个字节包含 2 个 4-bit 的码，所以 dim * 4 字节可以容纳 dim * 8 个 4-bit 码
    let code_length = dim << 2;
    //生成一个 512-bit 向量，里面 64 个字节全是 0x0f
    let low_mask = _mm512_set1_epi8(0x0f);

    // 四个 512 位寄存器，每个包含 32 个 i16 累加器
    let mut accu0 = _mm512_setzero_si512();
    let mut accu1 = _mm512_setzero_si512();
    let mut accu2 = _mm512_setzero_si512();
    let mut accu3 = _mm512_setzero_si512();

    // 每次迭代处理 64 字节（单次 AVX-512 加载对比两次 AVX2 加载）
    // 这是关键的性能优势：循环迭代次数减半。
    for i in (0..code_length).step_by(64) {
        // 一次性加载 64 字节的代码和查找表
        let c = _mm512_loadu_si512(packed_codes.as_ptr().add(i) as *const __m512i);
        let lut_val = _mm512_loadu_si512(lut.as_ptr().add(i) as *const __m512i);

        // 提取低位和高位半字节
        // lo 包含向量 0-15 的代码，hi 包含向量 16-31 的代码
        //把 c 的每个字节和 0x0f 做按位与，得到每个字节的低 4 位，也就是一个 4-bit code。结果 lo 中每个字节的值范围是 0~15。
        let lo = _mm512_and_si512(c, low_mask);
        //先把 c 按 16-bit 元素逻辑右移 4 位，再和 0x0f 按位与。这样得到每个原始字节的高 4 位，也就是同一个字节里的第二个 4-bit code。这行代码的作用是：从 c 的每个字节中提取高 4 位（高 nibble），得到另一组 4-bit code，存入 hi
        let hi = _mm512_and_si512(_mm512_srli_epi16(c, 4), low_mask);

        //用 lo 里的每个字节作为索引，在 lut_val 对应的 128-bit lane 的 16 字节 LUT 中查表。得到 res_lo，里面每个字节是对应 code 的距离值
        //一个 16-bit 元素里其实塞了两个向量的距离值
        let res_lo = _mm512_shuffle_epi8(lut_val, lo);
        let res_hi = _mm512_shuffle_epi8(lut_val, hi);

        //低 8 位的累加会产生进位，进位会跑到高 8 位，污染向量 B 的累加结果。
        accu0 = _mm512_add_epi16(accu0, res_lo);
        //upper 8 bits need extraction
        accu1 = _mm512_add_epi16(accu1, _mm512_srli_epi16(res_lo, 8));
        accu2 = _mm512_add_epi16(accu2, res_hi);
        accu3 = _mm512_add_epi16(accu3, _mm512_srli_epi16(res_hi, 8));
    }

    // 移除 accu0 和 accu2 的高 8 位的影响
    accu0 = _mm512_sub_epi16(accu0, _mm512_slli_epi16(accu1, 8));
    accu2 = _mm512_sub_epi16(accu2, _mm512_slli_epi16(accu3, 8));

    // 将 4 个通道的结果合并为最终输出
    // 每个累加器包含 4 个 __m128i 的数据，需要进行求和
    // 结果是 32 个 u16 值，可以放入单个 __m512i 中
    //ret1 负责合并 accu0 和 accu1（向量 0–15）
    let ret1 = _mm512_add_epi16(
        _mm512_mask_blend_epi64(0b11110000, accu0, accu1),
        _mm512_shuffle_i64x2::<0b01001110>(accu0, accu1),
    );
    let ret2 = _mm512_add_epi16(
        _mm512_mask_blend_epi64(0b11110000, accu2, accu3),
        _mm512_shuffle_i64x2::<0b01001110>(accu2, accu3),
    );
    // 最终合并：合并 ret1 (vecs 0-15) 和 ret2 (vecs 16-31)
    let mut ret = _mm512_setzero_si512();
    //[ ret1_块0, ret2_块2, ret1_块0, ret2_块2 ]
    ret = _mm512_add_epi16(ret, _mm512_shuffle_i64x2::<0b10001000>(ret1, ret2));
    //[ ret1_块1, ret2_块3, ret1_块1, ret2_块3 ]
    ret = _mm512_add_epi16(ret, _mm512_shuffle_i64x2::<0b11011101>(ret1, ret2));

    // 写回32 x u16
    _mm512_storeu_si512(results.as_mut_ptr() as *mut __m512i, ret);
}

//把 4-bit 打包码通过 LUT 变成 16 位贡献，低 8 位和高 8 位分别累加，最后合并成 i32
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f", enable = "avx512bw")]
unsafe fn accumulate_batch_highacc_avx512_impl(
    packed_codes: &[u8],
    lut_low8: &[u8],
    lut_high8: &[u8],
    dim: usize,
    results: &mut [i32; FASTSCAN_BATCH_SIZE],
) {
    use std::arch::x86_64::*;

    // Same fused two-plane traversal as the AVX2 path. A 1024-dimensional
    // chunk keeps each byte-plane reduction below the u16 wraparound limit.
    const CHUNK_DIM: usize = 1024;
    results.fill(0);

    let mut col = 0;
    while col < dim / 8 {
        let chunk_cols = (dim / 8 - col).min(CHUNK_DIM / 8);
        let byte_off = col * 32;
        let chunk_bytes = chunk_cols * 32;

        let codes = &packed_codes[byte_off..byte_off + chunk_bytes];
        let low = &lut_low8[byte_off..byte_off + chunk_bytes];
        let high = &lut_high8[byte_off..byte_off + chunk_bytes];
        let mut low0 = _mm512_setzero_si512();
        let mut low1 = _mm512_setzero_si512();
        let mut low2 = _mm512_setzero_si512();
        let mut low3 = _mm512_setzero_si512();
        let mut high0 = _mm512_setzero_si512();
        let mut high1 = _mm512_setzero_si512();
        let mut high2 = _mm512_setzero_si512();
        let mut high3 = _mm512_setzero_si512();
        let low_mask = _mm512_set1_epi8(0x0f);

        macro_rules! accumulate_plane {
            ($lut:expr, $base:expr, $lo:expr, $hi:expr, $a0:ident, $a1:ident, $a2:ident, $a3:ident) => {{
                let lut = _mm512_loadu_si512($lut.as_ptr().add($base) as *const __m512i);
                let res_lo = _mm512_shuffle_epi8(lut, $lo);
                let res_hi = _mm512_shuffle_epi8(lut, $hi);
                $a0 = _mm512_add_epi16($a0, res_lo);
                $a1 = _mm512_add_epi16($a1, _mm512_srli_epi16(res_lo, 8));
                $a2 = _mm512_add_epi16($a2, res_hi);
                $a3 = _mm512_add_epi16($a3, _mm512_srli_epi16(res_hi, 8));
            }};
        }

        for i in (0..chunk_bytes).step_by(64) {
            let c = _mm512_loadu_si512(codes.as_ptr().add(i) as *const __m512i);
            let lo = _mm512_and_si512(c, low_mask);
            let hi = _mm512_and_si512(_mm512_srli_epi16(c, 4), low_mask);
            accumulate_plane!(low, i, lo, hi, low0, low1, low2, low3);
            accumulate_plane!(high, i, lo, hi, high0, high1, high2, high3);
        }

        low0 = _mm512_sub_epi16(low0, _mm512_slli_epi16(low1, 8));
        low2 = _mm512_sub_epi16(low2, _mm512_slli_epi16(low3, 8));
        high0 = _mm512_sub_epi16(high0, _mm512_slli_epi16(high1, 8));
        high2 = _mm512_sub_epi16(high2, _mm512_slli_epi16(high3, 8));
        let low_ret1 = _mm512_add_epi16(
            _mm512_mask_blend_epi64(0b11110000, low0, low1),
            _mm512_shuffle_i64x2::<0b01001110>(low0, low1),
        );
        let low_ret2 = _mm512_add_epi16(
            _mm512_mask_blend_epi64(0b11110000, low2, low3),
            _mm512_shuffle_i64x2::<0b01001110>(low2, low3),
        );
        let mut low_ret = _mm512_setzero_si512();
        low_ret = _mm512_add_epi16(
            low_ret,
            _mm512_shuffle_i64x2::<0b10001000>(low_ret1, low_ret2),
        );
        low_ret = _mm512_add_epi16(
            low_ret,
            _mm512_shuffle_i64x2::<0b11011101>(low_ret1, low_ret2),
        );
        let high_ret1 = _mm512_add_epi16(
            _mm512_mask_blend_epi64(0b11110000, high0, high1),
            _mm512_shuffle_i64x2::<0b01001110>(high0, high1),
        );
        let high_ret2 = _mm512_add_epi16(
            _mm512_mask_blend_epi64(0b11110000, high2, high3),
            _mm512_shuffle_i64x2::<0b01001110>(high2, high3),
        );
        let mut high_ret = _mm512_setzero_si512();
        high_ret = _mm512_add_epi16(
            high_ret,
            _mm512_shuffle_i64x2::<0b10001000>(high_ret1, high_ret2),
        );
        high_ret = _mm512_add_epi16(
            high_ret,
            _mm512_shuffle_i64x2::<0b11011101>(high_ret1, high_ret2),
        );
        let low_lo = _mm512_cvtepu16_epi32(_mm512_castsi512_si256(low_ret));
        let low_hi = _mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64(low_ret, 1));
        let high_lo = _mm512_cvtepu16_epi32(_mm512_castsi512_si256(high_ret));
        let high_hi = _mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64(high_ret, 1));
        let outputs = [
            _mm512_add_epi32(low_lo, _mm512_slli_epi32(high_lo, 8)),
            _mm512_add_epi32(low_hi, _mm512_slli_epi32(high_hi, 8)),
        ];
        for (offset, output) in [0usize, 16].into_iter().zip(outputs) {
            let previous =
                _mm512_loadu_si512(results.as_ptr().add(offset) as *const __m512i);
            _mm512_storeu_si512(
                results.as_mut_ptr().add(offset) as *mut __m512i,
                _mm512_add_epi32(previous, output),
            );
        }
        col += chunk_cols;
    }

    // HACC stores the LUT as unsigned uint16 entries, matching RaBitQLib.
    // No signed-center bias is removed here; the lower-bound correction is
    // applied later through `sum_vl_lut`.
}

/// Exact one-chunk HACC reduction on CPUs with VBMI and VNNI.
/// Four i32 accumulators replace the two byte planes' carry-corrected u16
/// reductions. At dim <= 1024 the largest result is 256 * 65535 < i32::MAX.
/// Unsupported CPUs and multi-chunk dimensions keep the existing kernels.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vbmi,avx512vnni")]
unsafe fn accumulate_batch_highacc_vnni(
    packed_codes: &[u8],
    lut_low8: &[u8],
    lut_high8: &[u8],
    dim: usize,
    results: &mut [i32; FASTSCAN_BATCH_SIZE],
) {
    use std::arch::x86_64::*;
    assert!(dim > 0 && dim <= 1024 && dim.is_multiple_of(16));
    // Each 128-bit lane holds one four-coordinate codebook in KPERM0
    // row order. Group the four contributions for one original row into
    // adjacent bytes so unsigned-byte dot-products with ones sum to i32.
    // This is a register permutation, not a new LUT or code layout.
    const ROW_BOOKS: [u8; 64] = [
        0, 16, 32, 48, 2, 18, 34, 50, 4, 20, 36, 52, 6, 22, 38, 54, 8, 24, 40, 56, 10,
        26, 42, 58, 12, 28, 44, 60, 14, 30, 46, 62, 1, 17, 33, 49, 3, 19, 35, 51, 5, 21,
        37, 53, 7, 23, 39, 55, 9, 25, 41, 57, 11, 27, 43, 59, 13, 29, 45, 61, 15, 31, 47,
        63,
    ];
    let row_books = _mm512_loadu_si512(ROW_BOOKS.as_ptr().cast());
    let ones = _mm512_set1_epi8(1);
    let nibble_mask = _mm512_set1_epi8(15);
    let mut low0 = _mm512_setzero_si512();
    let mut low1 = _mm512_setzero_si512();
    let mut high0 = _mm512_setzero_si512();
    let mut high1 = _mm512_setzero_si512();
    let len = dim * 4;
    assert!(packed_codes.len() >= len);
    assert!(lut_low8.len() >= len && lut_high8.len() >= len);
    for i in (0..len).step_by(64) {
        let codes = _mm512_loadu_si512(packed_codes.as_ptr().add(i).cast());
        let lo = _mm512_and_si512(codes, nibble_mask);
        let hi = _mm512_and_si512(_mm512_srli_epi16(codes, 4), nibble_mask);
        let low_lut = _mm512_loadu_si512(lut_low8.as_ptr().add(i).cast());
        let high_lut = _mm512_loadu_si512(lut_high8.as_ptr().add(i).cast());
        let lows0 = _mm512_permutexvar_epi8(row_books, _mm512_shuffle_epi8(low_lut, lo));
        let lows1 = _mm512_permutexvar_epi8(row_books, _mm512_shuffle_epi8(low_lut, hi));
        let highs0 =
            _mm512_permutexvar_epi8(row_books, _mm512_shuffle_epi8(high_lut, lo));
        let highs1 =
            _mm512_permutexvar_epi8(row_books, _mm512_shuffle_epi8(high_lut, hi));
        low0 = _mm512_dpbusd_epi32(low0, lows0, ones);
        low1 = _mm512_dpbusd_epi32(low1, lows1, ones);
        high0 = _mm512_dpbusd_epi32(high0, highs0, ones);
        high1 = _mm512_dpbusd_epi32(high1, highs1, ones);
    }
    _mm512_storeu_si512(
        results.as_mut_ptr().cast(),
        _mm512_add_epi32(low0, _mm512_slli_epi32(high0, 8)),
    );
    _mm512_storeu_si512(
        results.as_mut_ptr().add(16).cast(),
        _mm512_add_epi32(low1, _mm512_slli_epi32(high1, 8)),
    );
}

/// 高精度累加的标量回退
/// 正确实现，可处理 KPERM0 置换
fn accumulate_batch_highacc_scalar(
    packed_codes: &[u8],
    lut_low8: &[u8],
    lut_high8: &[u8],
    dim: usize,
    results: &mut [i32; FASTSCAN_BATCH_SIZE],
) {
    // 与 accumulate_batch_scalar 结构相同，但使用高精度查找表 (LUT)
    // 打包格式（来自 pack_codes）按如下方式组织数据：
    // - 对于每一列（8 维 = 2 个码本）：
    // - 高 4 位组占 16 字节（维度：col*8+0..col*8+3）
    // - 低 4 位组占 16 字节（维度：col*8+4..col*8+7）
    // - 每个字节 j 包含：
    // - 低 4 位：向量 KPERM0[j] 的代码
    // - 高 4 位：向量 KPERM0[j] + 16 的代码

    let mut sums = [0i32; FASTSCAN_BATCH_SIZE];
    //每列处理 8 个维度，使用 2 个码本。
    let dim_bytes = dim / 8;
    // 遍历每一列，col 从 0 到 dim_bytes-1
    for col in 0..dim_bytes {
        let packed_offset = col * 32; //当前列在 packed_codes 中的起始字节偏移。每列 32 字节。
        let lut_offset_hi = (col * 2) * 16; //前列第一个码本（对应前 4 维）在 LUT 中的起始字节偏移。每列有 2 个码本，每个码本 16 个条目，所以 (col*2)*16。
        let lut_offset_lo = (col * 2 + 1) * 16; //当前列第二个码本（对应后 4 维）的起始偏移

        // 处理前 16 个打包字节，它们对应前 4 维（高 4-bit 组）。
        for j in 0..16 {
            let packed_byte = packed_codes[packed_offset + j]; //取出当前字节
            let code_lo = (packed_byte & 0x0F) as usize; //低 4 位，取值为 0..15，作为码本索引
            let code_hi = (packed_byte >> 4) as usize; //高 4 位，取值为 0..15

            let vec_idx_lo = KPERM0[j];
            let vec_idx_hi = KPERM0[j] + 16;

            // Reconstruct the unsigned uint16 LUT entry.
            let low_lo = lut_low8[lut_offset_hi + code_lo] as u16;
            let high_lo = lut_high8[lut_offset_hi + code_lo] as u16;
            let val_u16_lo = low_lo | (high_lo << 8);

            // Reconstruct the second unsigned uint16 LUT entry.
            let low_hi = lut_low8[lut_offset_hi + code_hi] as u16;
            let high_hi = lut_high8[lut_offset_hi + code_hi] as u16;
            let val_u16_hi = low_hi | (high_hi << 8);

            sums[vec_idx_lo] += val_u16_lo as i32;
            sums[vec_idx_hi] += val_u16_hi as i32;
        }

        //这段处理后 16 个打包字节，对应后 4 维（低 4-bit 组）。
        for j in 0..16 {
            let packed_byte = packed_codes[packed_offset + 16 + j];
            let code_lo = (packed_byte & 0x0F) as usize;
            let code_hi = (packed_byte >> 4) as usize;

            let vec_idx_lo = KPERM0[j];
            let vec_idx_hi = KPERM0[j] + 16;

            // Reconstruct unsigned uint16 value from low and high bytes.
            let low_lo = lut_low8[lut_offset_lo + code_lo] as u16;
            let high_lo = lut_high8[lut_offset_lo + code_lo] as u16;
            let val_u16_lo = low_lo | (high_lo << 8);

            // Reconstruct the second unsigned uint16 value.
            let low_hi = lut_low8[lut_offset_lo + code_hi] as u16;
            let high_hi = lut_high8[lut_offset_lo + code_hi] as u16;
            let val_u16_hi = low_hi | (high_hi << 8);

            sums[vec_idx_lo] += val_u16_lo as i32;
            sums[vec_idx_hi] += val_u16_hi as i32;
        }
    }
    //复制结果
    results.copy_from_slice(&sums);
}
fn accumulate_batch_scalar(
    packed_codes: &[u8],
    lut: &[i8],
    dim: usize,
    results: &mut [u16; FASTSCAN_BATCH_SIZE],
) {
    // Correct scalar implementation that handles KPERM0 permutation
    //
    // The packed format (from pack_codes) organizes data as follows:
    // - For each column (8 dimensions = 2 codebooks):
    //   - 16 bytes for high 4-bit group (dims col*8+0..col*8+3)
    //   - 16 bytes for low 4-bit group (dims col*8+4..col*8+7)
    // - Each byte j contains:
    //   - Low 4 bits: code for vector KPERM0[j]
    //   - High 4 bits: code for vector KPERM0[j] + 16
    //
    // The LUT is organized as: (dim/4) codebooks of 16 entries each
    // Codebook i handles dimensions i*4 .. i*4+3

    let mut sums = [0i32; FASTSCAN_BATCH_SIZE];

    // Process each column (8 dimensions = 2 codebooks at a time)
    let dim_bytes = dim / 8;

    for col in 0..dim_bytes {
        let packed_offset = col * 32;
        let lut_offset_hi = (col * 2) * 16; // Codebook for dims col*8+0..col*8+3
        let lut_offset_lo = (col * 2 + 1) * 16; // Codebook for dims col*8+4..col*8+7

        // Process high 4-bit group (first 16 packed bytes)
        for j in 0..16 {
            let packed_byte = packed_codes[packed_offset + j];
            let code_lo = (packed_byte & 0x0F) as usize;
            let code_hi = (packed_byte >> 4) as usize;

            // KPERM0 maps packed position to vector index
            let vec_idx_lo = KPERM0[j];
            let vec_idx_hi = KPERM0[j] + 16;

            // Cast to u8 to treat as unsigned 0..255 (matching AVX2 behavior)
            // lut is i8, so we cast to u8 to interpret bits as unsigned
            sums[vec_idx_lo] += (lut[lut_offset_hi + code_lo] as u8) as i32;
            sums[vec_idx_hi] += (lut[lut_offset_hi + code_hi] as u8) as i32;
        }

        // Process low 4-bit group (next 16 packed bytes)
        for j in 0..16 {
            let packed_byte = packed_codes[packed_offset + 16 + j];
            let code_lo = (packed_byte & 0x0F) as usize;
            let code_hi = (packed_byte >> 4) as usize;

            let vec_idx_lo = KPERM0[j];
            let vec_idx_hi = KPERM0[j] + 16;

            sums[vec_idx_lo] += (lut[lut_offset_lo + code_lo] as u8) as i32;
            sums[vec_idx_hi] += (lut[lut_offset_lo + code_hi] as u8) as i32;
        }
    }

    // Convert to u16
    for i in 0..FASTSCAN_BATCH_SIZE {
        results[i] = sums[i] as u16;
    }
}

// ============================================================================
// Packed Ex-Code Dot Product Functions (C++-style, no unpacking)
// ============================================================================
// These functions compute inner products directly on packed ex-code data,
// matching C++ implementation for maximum performance.
// 打包 Ex-Code 点积函数（C++ 风格，无需解包）
// =============================================================================
// 这些函数直接对打包的 Ex-Code 数据计算内积，
// 匹配 C++ 实现以实现最佳性能。
// 参考：C++ space.hpp:268-598（excode_ipimpl 命名空间）
/// f32 查询向量与压缩后的 2 位 ex_code 的内积（总共 3 位 RaBitQ）
/// 参考：C++ ip16_fxu2_avx512
///
/// # 参数
/// * `query` - 查询向量（f32，长度必须为 padded_dim）
/// * `packed_ex_code` - 压缩后的 2 位 ex_code（padded_dim * 2 / 8 字节）
/// * `padded_dim` - 填充维度（必须是 16 的倍数）
#[inline]
pub fn ip_packed_ex2_f32(query: &[f32], packed_ex_code: &[u8], padded_dim: usize) -> f32 {
    debug_assert_eq!(query.len(), padded_dim);
    debug_assert_eq!(packed_ex_code.len(), (padded_dim * 2).div_ceil(8));
    debug_assert!(
        padded_dim.is_multiple_of(16),
        "padded_dim must be multiple of 16 for 2-bit"
    );

    //优先级 Prioritize AVX512 > AVX2 > Scalar
    // 运行时检测：优先级 AVX512 > AVX2 > Scalar（与构建配置无关）
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx512f") {
            return unsafe {
                ip_packed_ex2_f32_avx512(query, packed_ex_code, padded_dim)
            };
        }
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            return unsafe { ip_packed_ex2_f32_avx2(query, packed_ex_code, padded_dim) };
        }
    }

    ip_packed_ex2_f32_scalar(query, packed_ex_code, padded_dim)
}

// ----------------------------------------------------------------------------
// 标量实现
// ----------------------------------------------------------------------------
#[inline]
#[allow(dead_code)]
#[allow(clippy::needless_range_loop)]
fn ip_packed_ex2_f32_scalar(
    query: &[f32],
    packed_ex_code: &[u8],
    padded_dim: usize,
) -> f32 {
    // 解包 C++ 兼容格式并计算点积
    // 格式：16 个代码打包成 4 个字节，采用交错布局
    let mut sum = 0.0f32; //最终点积结果保存在这里
    let mut code_idx = 0; //逻辑索引

    for chunk in 0..(padded_dim / 16) {
        let base = chunk * 4;
        // 读4字节作为u32 (小端存储)
        let compact = u32::from_le_bytes([
            packed_ex_code[base],
            packed_ex_code[base + 1],
            packed_ex_code[base + 2],
            packed_ex_code[base + 3],
        ]);
        // 使用 C++ 格式（交错 2 位值）提取 16 个代码
        for i in 0..4 {
            let byte_offset = i * 8;
            // 从4个移位版本中分别提取4个代码
            let c0 = ((compact >> byte_offset) & 0x3) as f32;
            let c1 = ((compact >> (byte_offset + 2)) & 0x3) as f32;
            let c2 = ((compact >> (byte_offset + 4)) & 0x3) as f32;
            let c3 = ((compact >> (byte_offset + 6)) & 0x3) as f32;

            sum += c0 * query[code_idx];
            sum += c1 * query[code_idx + 4];
            sum += c2 * query[code_idx + 8];
            sum += c3 * query[code_idx + 12];
            code_idx += 1;
        }
        code_idx += 12; // 跳到下一个块
    }
    sum
}

#[inline]
#[allow(dead_code)]
#[allow(clippy::needless_range_loop)]
fn ip_packed_ex6_f32_scalar(
    query: &[f32],
    packed_ex_code: &[u8],
    padded_dim: usize,
) -> f32 {
    // 解包 C++ 兼容的 6 位格式并计算点积
    // 格式：16 个代码打包成 12 个字节
    // - 前 8 个字节：低 4 位（交错排列：偶数位在低半字节，奇数位在高半字节）
    // - 接下来 4 个字节：高 2 位（交错排列，类似于 2 位打包）
    let mut sum = 0.0f32;
    let mut code_idx = 0;

    for chunk in 0..(padded_dim / 16) {
        let base = chunk * 12;
        // 读低4位(8 bytes)
        let compact4 = u64::from_le_bytes([
            packed_ex_code[base],
            packed_ex_code[base + 1],
            packed_ex_code[base + 2],
            packed_ex_code[base + 3],
            packed_ex_code[base + 4],
            packed_ex_code[base + 5],
            packed_ex_code[base + 6],
            packed_ex_code[base + 7],
        ]);

        //读高2位（4字节）
        let compact2 = u32::from_le_bytes([
            packed_ex_code[base + 8],
            packed_ex_code[base + 9],
            packed_ex_code[base + 10],
            packed_ex_code[base + 11],
        ]);

        //为所有的16个字节码提取低4位
        let mut lower_4bits = [0u16; 16];
        for i in 0..8 {
            let byte_val = ((compact4 >> (i * 8)) & 0xFF) as u8;
            // 逻辑索引 0..7 的低 4 位来自 8 个字节的低 nibble。
            // 逻辑索引 8..15 的低 4 位来自这 8 个字节的高 nibble。
            lower_4bits[i] = (byte_val & 0x0F) as u16; //第 i 个字节的低 4 位
            lower_4bits[i + 8] = ((byte_val >> 4) & 0x0F) as u16; //第 i 个字节的高 4 位
        }
        // 提取所有 16 个代码的高 2 位（使用 2 位交错格式）
        let mut upper_2bits = [0u16; 16];
        for i in 0..4 {
            let byte_offset = i * 8;
            upper_2bits[i] = ((compact2 >> byte_offset) & 0x3) as u16;
            upper_2bits[i + 4] = ((compact2 >> (byte_offset + 2)) & 0x3) as u16;
            upper_2bits[i + 8] = ((compact2 >> (byte_offset + 4)) & 0x3) as u16;
            upper_2bits[i + 12] = ((compact2 >> (byte_offset + 6)) & 0x3) as u16;
        }

        //合并计算点积
        for i in 0..16 {
            let code = (lower_4bits[i] | (upper_2bits[i] << 4)) as f32;
            sum += code * query[code_idx + i];
        }
        code_idx += 16;
    }
    sum
}

// ----------------------------------------------------------------------------
// AVX2 实现（优化后）
// ----------------------------------------------------------------------------
#[target_feature(enable = "avx2,fma")]
#[allow(dead_code)]
unsafe fn ip_packed_ex2_f32_avx2(
    query: &[f32],
    packed_ex_code: &[u8],
    padded_dim: usize,
) -> f32 {
    use std::arch::x86_64::{
        __m128, _mm_add_ps, _mm_add_ss, _mm_cvtss_f32, _mm_movehl_ps, _mm_shuffle_ps,
        _mm_unpackhi_epi64, _mm256_castps256_ps128, _mm256_cvtepi8_epi32,
        _mm256_cvtepi32_ps, _mm256_extractf128_ps, _mm256_fmadd_ps, _mm256_loadu_ps,
        _mm256_setzero_ps,
    };

    let groups = padded_dim / 16;
    let code_ptr = packed_ex_code.as_ptr();
    let query_ptr = query.as_ptr();
    let mut sum = _mm256_setzero_ps();

    for g in 0..groups {
        let word = std::ptr::read_unaligned(code_ptr.add(g * 4) as *const i32);
        let code_masked = ex2_codes_16(word);

        let code_f32_lo = _mm256_cvtepi32_ps(_mm256_cvtepi8_epi32(code_masked));
        let query_lo = _mm256_loadu_ps(query_ptr.add(g * 16));
        sum = _mm256_fmadd_ps(code_f32_lo, query_lo, sum);

        // 把高 64 位复制到低 64 位，再取码 8-15
        let code_masked_hi = _mm_unpackhi_epi64(code_masked, code_masked);
        let code_f32_hi = _mm256_cvtepi32_ps(_mm256_cvtepi8_epi32(code_masked_hi));
        let query_hi = _mm256_loadu_ps(query_ptr.add(g * 16 + 8));
        sum = _mm256_fmadd_ps(code_f32_hi, query_hi, sum);
    }

    let sum_128: __m128 =
        _mm_add_ps(_mm256_castps256_ps128(sum), _mm256_extractf128_ps(sum, 1));
    let sum_64 = _mm_add_ps(sum_128, _mm_movehl_ps(sum_128, sum_128));
    let sum_32 = _mm_add_ss(sum_64, _mm_shuffle_ps(sum_64, sum_64, 0x55));
    _mm_cvtss_f32(sum_32)
}

#[target_feature(enable = "avx2,fma")]
#[allow(dead_code)]
unsafe fn ip_packed_ex6_f32_avx2(
    query: &[f32],
    packed_ex_code: &[u8],
    padded_dim: usize,
) -> f32 {
    use std::arch::x86_64::{
        __m128, _mm_add_ps, _mm_add_ss, _mm_cvtss_f32, _mm_movehl_ps, _mm_shuffle_ps,
        _mm_unpackhi_epi64, _mm256_castps256_ps128, _mm256_cvtepi8_epi32,
        _mm256_cvtepi32_ps, _mm256_extractf128_ps, _mm256_fmadd_ps, _mm256_loadu_ps,
        _mm256_setzero_ps,
    };

    let groups = padded_dim / 16;
    let code_ptr = packed_ex_code.as_ptr();
    let query_ptr = query.as_ptr();
    let mut sum = _mm256_setzero_ps();

    for g in 0..groups {
        let c6 = ex6_codes_16(code_ptr.add(g * 12));

        let code_f32_lo = _mm256_cvtepi32_ps(_mm256_cvtepi8_epi32(c6));
        let query_lo = _mm256_loadu_ps(query_ptr.add(g * 16));
        sum = _mm256_fmadd_ps(code_f32_lo, query_lo, sum);

        let c6_hi = _mm_unpackhi_epi64(c6, c6);
        let code_f32_hi = _mm256_cvtepi32_ps(_mm256_cvtepi8_epi32(c6_hi));
        let query_hi = _mm256_loadu_ps(query_ptr.add(g * 16 + 8));
        sum = _mm256_fmadd_ps(code_f32_hi, query_hi, sum);
    }

    let sum_128: __m128 =
        _mm_add_ps(_mm256_castps256_ps128(sum), _mm256_extractf128_ps(sum, 1));
    let sum_64 = _mm_add_ps(sum_128, _mm_movehl_ps(sum_128, sum_128));
    let sum_32 = _mm_add_ss(sum_64, _mm_shuffle_ps(sum_64, sum_64, 0x55));
    _mm_cvtss_f32(sum_32)
}

// ----------------------------------------------------------------------------
// AVX512 实现（最高性能）
// ----------------------------------------------------------------------------
/// AVX512 实现的 2 位 excode 内积
/// 参考：space.hpp 中的 C++ ip16_fxu2_avx512:293-316
#[target_feature(enable = "avx512f")]
/// 从 4 个打包字节取出 16 个 2-bit 码（C++ 交错布局），一字节一个码
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
unsafe fn ex2_codes_16(word: i32) -> std::arch::x86_64::__m128i {
    use std::arch::x86_64::{
        _mm_and_si128, _mm_cvtsi32_si128, _mm_set1_epi8, _mm_setr_epi32,
        _mm_shuffle_epi32, _mm_srlv_epi32,
    };

    // 广播到 4 个 dword 后按 [0,2,4,6] 移位再掩码，替代 4 次标量移位 + set_epi32
    let v = _mm_shuffle_epi32(_mm_cvtsi32_si128(word), 0b0000_0000);
    _mm_and_si128(
        _mm_srlv_epi32(v, _mm_setr_epi32(0, 2, 4, 6)),
        _mm_set1_epi8(0b00000011),
    )
}

/// 从 12 个打包字节取出 16 个 6-bit 码（低 4 位 8 字节 + 高 2 位 4 字节），一字节一个码
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
unsafe fn ex6_codes_16(code_ptr: *const u8) -> std::arch::x86_64::__m128i {
    use std::arch::x86_64::{
        _mm_and_si128, _mm_blend_epi32, _mm_cvtsi32_si128, _mm_cvtsi64_si128,
        _mm_or_si128, _mm_set1_epi8, _mm_setr_epi32, _mm_shuffle_epi32, _mm_sllv_epi32,
        _mm_srli_epi16, _mm_srlv_epi32, _mm_unpacklo_epi64,
    };

    // 低 4 位：字节 j 的低半字节是码 j，高半字节是码 j+8
    let v4 = _mm_cvtsi64_si128(std::ptr::read_unaligned(code_ptr as *const i64));
    let lo = _mm_and_si128(v4, _mm_set1_epi8(0x0F));
    let hi = _mm_and_si128(_mm_srli_epi16(v4, 4), _mm_set1_epi8(0x0F));
    let c4 = _mm_unpacklo_epi64(lo, hi);

    // 高 2 位：字节 j 内的 4 个码（j、j+4、j+8、j+12）在 bit 对 0-1/2-3/4-5/6-7，
    // 逐组移到每个字节的 bit 4-5。前 3 组左移 [4,2,0]，第 4 组右移 2，再混合——
    // 这与原来的标量写法逐位等价（不能统一成 "先左移 4 再右移"，那样会丢掉 dword 高位）
    let compact2 = std::ptr::read_unaligned(code_ptr.add(8) as *const i32);
    let b = _mm_shuffle_epi32(_mm_cvtsi32_si128(compact2), 0b0000_0000);
    let left = _mm_sllv_epi32(b, _mm_setr_epi32(4, 2, 0, 0));
    let right = _mm_srlv_epi32(b, _mm_setr_epi32(0, 0, 0, 2));
    let c2 = _mm_and_si128(
        _mm_blend_epi32::<0b1000>(left, right),
        _mm_set1_epi8(0b00110000),
    );

    _mm_or_si128(c2, c4)
}

unsafe fn ip_packed_ex2_f32_avx512(
    query: &[f32],
    packed_ex_code: &[u8],
    padded_dim: usize,
) -> f32 {
    use std::arch::x86_64::{
        _mm512_cvtepi8_epi32, _mm512_cvtepi32_ps, _mm512_fmadd_ps, _mm512_loadu_ps,
        _mm512_reduce_add_ps, _mm512_setzero_ps,
    };

    let groups = padded_dim / 16;
    let code_ptr = packed_ex_code.as_ptr();
    let query_ptr = query.as_ptr();
    let mut sum = _mm512_setzero_ps();

    for g in 0..groups {
        let word = std::ptr::read_unaligned(code_ptr.add(g * 4) as *const i32);
        let cf = _mm512_cvtepi32_ps(_mm512_cvtepi8_epi32(ex2_codes_16(word)));
        let q = _mm512_loadu_ps(query_ptr.add(g * 16));
        sum = _mm512_fmadd_ps(cf, q, sum);
    }

    _mm512_reduce_add_ps(sum)
}

#[cfg(target_arch = "x86_64")]
#[inline]
#[target_feature(enable = "avx512f,avx2")]
unsafe fn ip_packed_ex6_f32_avx512_16(
    query: &[f32],
    packed_ex_code: &[u8],
    padded_dim: usize,
) -> f32 {
    use std::arch::x86_64::{
        _mm512_cvtepi8_epi32, _mm512_cvtepi32_ps, _mm512_fmadd_ps, _mm512_loadu_ps,
        _mm512_reduce_add_ps, _mm512_setzero_ps,
    };

    let groups = padded_dim / 16;
    let code_ptr = packed_ex_code.as_ptr();
    let query_ptr = query.as_ptr();
    let mut sum = _mm512_setzero_ps();

    for g in 0..groups {
        let c6 = ex6_codes_16(code_ptr.add(g * 12));
        let cf = _mm512_cvtepi32_ps(_mm512_cvtepi8_epi32(c6));
        let q = _mm512_loadu_ps(query_ptr.add(g * 16));
        sum = _mm512_fmadd_ps(cf, q, sum);
    }

    _mm512_reduce_add_ps(sum)
}

/// Decode two adjacent 16-code groups together, preserving the stored layout.
#[cfg(target_arch = "x86_64")]
#[inline]
#[target_feature(enable = "avx2")]
unsafe fn ex6_codes_32(code_ptr: *const u8) -> std::arch::x86_64::__m256i {
    use std::arch::x86_64::*;
    let words = _mm256_set_m128i(
        _mm_cvtsi64_si128(std::ptr::read_unaligned(code_ptr.add(12).cast::<i64>())),
        _mm_cvtsi64_si128(std::ptr::read_unaligned(code_ptr.cast::<i64>())),
    );
    let low = _mm256_and_si256(words, _mm256_set1_epi8(15));
    let high = _mm256_and_si256(_mm256_srli_epi16::<4>(words), _mm256_set1_epi8(15));
    let code4 = _mm256_unpacklo_epi64(low, high);
    let high_words = _mm256_set_m128i(
        _mm_shuffle_epi32::<0>(_mm_cvtsi32_si128(std::ptr::read_unaligned(
            code_ptr.add(20).cast::<i32>(),
        ))),
        _mm_shuffle_epi32::<0>(_mm_cvtsi32_si128(std::ptr::read_unaligned(
            code_ptr.add(8).cast::<i32>(),
        ))),
    );
    // Shift right before moving the selected bit pairs to bits 4-5. Shifting
    // left first would discard the most significant input pair of a dword.
    let pairs = _mm256_srlv_epi32(high_words, _mm256_setr_epi32(0, 2, 4, 6, 0, 2, 4, 6));
    let code2 = _mm256_and_si256(_mm256_slli_epi16::<4>(pairs), _mm256_set1_epi8(0x30));
    _mm256_or_si256(code4, code2)
}

/// Decode four 16-coordinate groups using two byte permutations. The masked
/// load reads exactly 48 bytes, including at the end of a persisted code slice.
#[cfg(target_arch = "x86_64")]
#[inline]
#[target_feature(enable = "avx512f,avx512bw,avx512vbmi")]
unsafe fn ex6_codes_64_vbmi(code: *const u8) -> std::arch::x86_64::__m512i {
    use std::arch::x86_64::*;
    const fn indices(high: bool) -> [u8; 64] {
        let mut result = [0; 64];
        let mut i = 0;
        while i < 64 {
            result[i] = ((i / 16) * 12 + if high { 8 + i % 4 } else { i % 8 }) as u8;
            i += 1;
        }
        result
    }
    const LOW: [u8; 64] = indices(false);
    const HIGH: [u8; 64] = indices(true);
    const SHIFTS: [u16; 32] = [
        0, 0, 2, 2, 4, 4, 6, 6, 0, 0, 2, 2, 4, 4, 6, 6, 0, 0, 2, 2, 4, 4, 6, 6, 0, 0, 2,
        2, 4, 4, 6, 6,
    ];
    let bytes = _mm512_maskz_loadu_epi8((1u64 << 48) - 1, code.cast());
    let low = _mm512_permutexvar_epi8(_mm512_loadu_si512(LOW.as_ptr().cast()), bytes);
    let high = _mm512_permutexvar_epi8(_mm512_loadu_si512(HIGH.as_ptr().cast()), bytes);
    let nibbles =
        _mm512_mask_blend_epi8(0xff00ff00ff00ff00, low, _mm512_srli_epi16::<4>(low));
    let pairs = _mm512_srlv_epi16(high, _mm512_loadu_si512(SHIFTS.as_ptr().cast()));
    _mm512_or_si512(
        _mm512_and_si512(nibbles, _mm512_set1_epi8(15)),
        _mm512_and_si512(_mm512_slli_epi16::<4>(pairs), _mm512_set1_epi8(0x30)),
    )
}

#[cfg(target_arch = "x86_64")]
#[inline]
#[target_feature(enable = "avx512f,avx512bw,avx512vbmi")]
unsafe fn ip_packed_ex6_f32_vbmi(query: &[f32], packed: &[u8], dim: usize) -> f32 {
    use std::arch::x86_64::*;
    debug_assert_eq!(query.len(), dim);
    debug_assert_eq!(packed.len(), dim * 6 / 8);
    debug_assert!(dim.is_multiple_of(16));
    let mut sum = _mm512_setzero_ps();
    let mut offset = 0;
    while offset + 64 <= dim {
        let values = ex6_codes_64_vbmi(packed.as_ptr().add(offset * 6 / 8));
        macro_rules! accumulate {
            ($part:literal) => {{
                let bytes = _mm512_extracti32x4_epi32::<$part>(values);
                let codes = _mm512_cvtepi32_ps(_mm512_cvtepi8_epi32(bytes));
                sum = _mm512_fmadd_ps(
                    codes,
                    _mm512_loadu_ps(query.as_ptr().add(offset + $part * 16)),
                    sum,
                );
            }};
        }
        // Preserve the original FMA chain and horizontal reduction exactly.
        accumulate!(0);
        accumulate!(1);
        accumulate!(2);
        accumulate!(3);
        offset += 64;
    }
    while offset < dim {
        let codes = ex6_codes_16(packed.as_ptr().add(offset * 6 / 8));
        let codes = _mm512_cvtepi32_ps(_mm512_cvtepi8_epi32(codes));
        sum = _mm512_fmadd_ps(codes, _mm512_loadu_ps(query.as_ptr().add(offset)), sum);
        offset += 16;
    }
    _mm512_reduce_add_ps(sum)
}

/// f32 查询向量与打包后的 6 位 ex_code 的内积（总共 7 位 RaBitQ）
/// 参考：C++ ip16_fxu6_avx512
///
/// # 参数
/// * `query` - 查询向量（f32，长度必须为 padded_dim）
/// * `packed_ex_code` - 打包后的 6 位 ex_code（padded_dim * 6 / 8 字节）
/// * `padded_dim` - 填充维度（必须是 16 的倍数）
#[inline]
pub fn ip_packed_ex6_f32(query: &[f32], packed_ex_code: &[u8], padded_dim: usize) -> f32 {
    debug_assert_eq!(query.len(), padded_dim);
    debug_assert_eq!(packed_ex_code.len(), (padded_dim * 6).div_ceil(8));
    debug_assert!(
        padded_dim.is_multiple_of(16),
        "padded_dim must be multiple of 16 for 6-bit"
    );

    // 优先级 AVX512 > AVX2 > Scalar
    // 运行时检测：优先级 AVX512 > AVX2 > Scalar（与构建配置无关）
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx512f")
            && is_x86_feature_detected!("avx512bw")
            && is_x86_feature_detected!("avx512vbmi")
        {
            return unsafe { ip_packed_ex6_f32_vbmi(query, packed_ex_code, padded_dim) };
        }
        if is_x86_feature_detected!("avx512f") {
            return unsafe {
                ip_packed_ex6_f32_avx512(query, packed_ex_code, padded_dim)
            };
        }
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            return unsafe { ip_packed_ex6_f32_avx2(query, packed_ex_code, padded_dim) };
        }
    }

    ip_packed_ex6_f32_scalar(query, packed_ex_code, padded_dim)
}

/// AVX512 实现的 6 位 excode 内积
/// 参考：space.hpp 中的 C++ ip16_fxu6_avx512:456-486
#[target_feature(enable = "avx512f")]
unsafe fn ip_packed_ex6_f32_avx512(
    query: &[f32],
    packed_ex_code: &[u8],
    padded_dim: usize,
) -> f32 {
    use std::arch::x86_64::*;
    // Longer, sparse-refinement scans did not improve end-to-end. Keep their
    // original decoder rather than enabling a microbenchmark-only speedup.
    if padded_dim > 512 {
        return ip_packed_ex6_f32_avx512_16(query, packed_ex_code, padded_dim);
    }
    let mut sum = _mm512_setzero_ps();
    let mut offset = 0;
    while offset + 32 <= padded_dim {
        let codes = ex6_codes_32(packed_ex_code.as_ptr().add(offset * 6 / 8));
        let first =
            _mm512_cvtepi32_ps(_mm512_cvtepi8_epi32(_mm256_castsi256_si128(codes)));
        let second = _mm512_cvtepi32_ps(_mm512_cvtepi8_epi32(
            _mm256_extracti128_si256::<1>(codes),
        ));
        // Keep exactly the original one-accumulator FMA chain and reduction.
        sum = _mm512_fmadd_ps(first, _mm512_loadu_ps(query.as_ptr().add(offset)), sum);
        sum = _mm512_fmadd_ps(
            second,
            _mm512_loadu_ps(query.as_ptr().add(offset + 16)),
            sum,
        );
        offset += 32;
    }
    if offset < padded_dim {
        let codes = ex6_codes_16(packed_ex_code.as_ptr().add(offset * 6 / 8));
        let values = _mm512_cvtepi32_ps(_mm512_cvtepi8_epi32(codes));
        sum = _mm512_fmadd_ps(values, _mm512_loadu_ps(query.as_ptr().add(offset)), sum);
    }
    _mm512_reduce_add_ps(sum)
}
#[allow(clippy::too_many_arguments)]
pub fn compute_batch_distances_u16(
    accu_res: &[u16; FASTSCAN_BATCH_SIZE],
    lut_delta: f32,
    lut_sum_vl: f32,
    batch_f_add: &[f32],
    batch_f_rescale: &[f32],
    batch_f_error: &[f32],
    g_add: f32,
    g_error: f32,
    k1x_sum_q: f32,
    ip_x0_qr: &mut [f32; FASTSCAN_BATCH_SIZE],
    est_distance: &mut [f32; FASTSCAN_BATCH_SIZE],
    lower_bound: &mut [f32; FASTSCAN_BATCH_SIZE],
) {
    #[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
    unsafe {
        compute_batch_distances_u16_avx2(
            accu_res,
            lut_delta,
            lut_sum_vl,
            batch_f_add,
            batch_f_rescale,
            batch_f_error,
            g_add,
            g_error,
            k1x_sum_q,
            ip_x0_qr,
            est_distance,
            lower_bound,
        );
    }

    #[cfg(not(all(target_arch = "x86_64", target_feature = "avx2")))]
    {
        compute_batch_distances_u16_scalar(
            accu_res,
            lut_delta,
            lut_sum_vl,
            batch_f_add,
            batch_f_rescale,
            batch_f_error,
            g_add,
            g_error,
            k1x_sum_q,
            ip_x0_qr,
            est_distance,
            lower_bound,
        );
    }
}

/// Compute batch distances for i32 accumulators (high-accuracy mode)
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn compute_batch_distances_i32(
    accu_res: &[i32; FASTSCAN_BATCH_SIZE],
    lut_delta: f32,
    lut_sum_vl: f32,
    batch_f_add: &[f32],
    batch_f_rescale: &[f32],
    batch_f_error: &[f32],
    g_add: f32,
    g_error: f32,
    k1x_sum_q: f32,
    ip_x0_qr: &mut [f32; FASTSCAN_BATCH_SIZE],
    est_distance: &mut [f32; FASTSCAN_BATCH_SIZE],
    lower_bound: &mut [f32; FASTSCAN_BATCH_SIZE],
) {
    #[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
    unsafe {
        compute_batch_distances_i32_avx2(
            accu_res,
            lut_delta,
            lut_sum_vl,
            batch_f_add,
            batch_f_rescale,
            batch_f_error,
            g_add,
            g_error,
            k1x_sum_q,
            ip_x0_qr,
            est_distance,
            lower_bound,
        );
    }

    #[cfg(not(all(target_arch = "x86_64", target_feature = "avx2")))]
    {
        compute_batch_distances_i32_scalar(
            accu_res,
            lut_delta,
            lut_sum_vl,
            batch_f_add,
            batch_f_rescale,
            batch_f_error,
            g_add,
            g_error,
            k1x_sum_q,
            ip_x0_qr,
            est_distance,
            lower_bound,
        );
    }
}

// Scalar implementation (fallback)
#[allow(dead_code, clippy::too_many_arguments)]
fn compute_batch_distances_u16_scalar(
    accu_res: &[u16; FASTSCAN_BATCH_SIZE],
    lut_delta: f32,
    lut_sum_vl: f32,
    batch_f_add: &[f32],
    batch_f_rescale: &[f32],
    batch_f_error: &[f32],
    g_add: f32,
    g_error: f32,
    k1x_sum_q: f32,
    ip_x0_qr: &mut [f32; FASTSCAN_BATCH_SIZE],
    est_distance: &mut [f32; FASTSCAN_BATCH_SIZE],
    lower_bound: &mut [f32; FASTSCAN_BATCH_SIZE],
) {
    for i in 0..FASTSCAN_BATCH_SIZE {
        // Interpret u16 as unsigned (0..65535)
        // This matches AVX2 behavior (cvtepu16_epi32)
        let accu = accu_res[i] as f32;
        ip_x0_qr[i] = lut_delta * accu + lut_sum_vl;
        est_distance[i] =
            batch_f_add[i] + g_add + batch_f_rescale[i] * (ip_x0_qr[i] + k1x_sum_q);
        lower_bound[i] = est_distance[i] - batch_f_error[i] * g_error;
    }
}

#[allow(dead_code, clippy::too_many_arguments)]
fn compute_batch_distances_i32_scalar(
    accu_res: &[i32; FASTSCAN_BATCH_SIZE],
    lut_delta: f32,
    lut_sum_vl: f32,
    batch_f_add: &[f32],
    batch_f_rescale: &[f32],
    batch_f_error: &[f32],
    g_add: f32,
    g_error: f32,
    k1x_sum_q: f32,
    ip_x0_qr: &mut [f32; FASTSCAN_BATCH_SIZE],
    est_distance: &mut [f32; FASTSCAN_BATCH_SIZE],
    lower_bound: &mut [f32; FASTSCAN_BATCH_SIZE],
) {
    for i in 0..FASTSCAN_BATCH_SIZE {
        let accu = accu_res[i] as f32;
        ip_x0_qr[i] = lut_delta * accu + lut_sum_vl;
        est_distance[i] =
            batch_f_add[i] + g_add + batch_f_rescale[i] * (ip_x0_qr[i] + k1x_sum_q);
        lower_bound[i] = est_distance[i] - batch_f_error[i] * g_error;
    }
}

// AVX2 implementation (8 f32 per SIMD lane)
#[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
#[target_feature(enable = "avx2")]
#[allow(clippy::too_many_arguments)]
unsafe fn compute_batch_distances_u16_avx2(
    accu_res: &[u16; FASTSCAN_BATCH_SIZE],
    lut_delta: f32,
    lut_sum_vl: f32,
    batch_f_add: &[f32],
    batch_f_rescale: &[f32],
    batch_f_error: &[f32],
    g_add: f32,
    g_error: f32,
    k1x_sum_q: f32,
    ip_x0_qr: &mut [f32; FASTSCAN_BATCH_SIZE],
    est_distance: &mut [f32; FASTSCAN_BATCH_SIZE],
    lower_bound: &mut [f32; FASTSCAN_BATCH_SIZE],
) {
    unsafe {
        use std::arch::x86_64::*;

        let delta_vec = _mm256_set1_ps(lut_delta);
        let sum_vl_vec = _mm256_set1_ps(lut_sum_vl);
        let g_add_vec = _mm256_set1_ps(g_add);
        let g_error_vec = _mm256_set1_ps(g_error);
        let k1x_sum_q_vec = _mm256_set1_ps(k1x_sum_q);

        // Process 32 elements in 4 iterations (8 f32 per iteration)
        for i in (0..FASTSCAN_BATCH_SIZE).step_by(8) {
            // Load u16 accumulators and convert to f32
            let accu_u16 = _mm_loadu_si128(accu_res[i..].as_ptr() as *const __m128i);
            let accu_i32 = _mm256_cvtepu16_epi32(accu_u16);
            let accu_f32 = _mm256_cvtepi32_ps(accu_i32);

            // ip_x0_qr = delta * accu + sum_vl
            let ip_vec = _mm256_fmadd_ps(delta_vec, accu_f32, sum_vl_vec);
            _mm256_storeu_ps(&mut ip_x0_qr[i], ip_vec);

            // Load batch parameters
            let f_add_vec = _mm256_loadu_ps(&batch_f_add[i]);
            let f_rescale_vec = _mm256_loadu_ps(&batch_f_rescale[i]);
            let f_error_vec = _mm256_loadu_ps(&batch_f_error[i]);

            // est_distance = f_add + g_add + f_rescale * (ip_x0_qr + k1x_sum_q)
            let ip_plus_k1x = _mm256_add_ps(ip_vec, k1x_sum_q_vec);
            let rescale_term = _mm256_mul_ps(f_rescale_vec, ip_plus_k1x);
            let est_vec = _mm256_add_ps(f_add_vec, g_add_vec);
            let est_vec = _mm256_add_ps(est_vec, rescale_term);
            _mm256_storeu_ps(&mut est_distance[i], est_vec);

            // lower_bound = est_distance - f_error * g_error
            let error_term = _mm256_mul_ps(f_error_vec, g_error_vec);
            let lower_vec = _mm256_sub_ps(est_vec, error_term);
            _mm256_storeu_ps(&mut lower_bound[i], lower_vec);
        }
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
#[target_feature(enable = "avx2")]
#[allow(clippy::too_many_arguments)]
unsafe fn compute_batch_distances_i32_avx2(
    accu_res: &[i32; FASTSCAN_BATCH_SIZE],
    lut_delta: f32,
    lut_sum_vl: f32,
    batch_f_add: &[f32],
    batch_f_rescale: &[f32],
    batch_f_error: &[f32],
    g_add: f32,
    g_error: f32,
    k1x_sum_q: f32,
    ip_x0_qr: &mut [f32; FASTSCAN_BATCH_SIZE],
    est_distance: &mut [f32; FASTSCAN_BATCH_SIZE],
    lower_bound: &mut [f32; FASTSCAN_BATCH_SIZE],
) {
    unsafe {
        use std::arch::x86_64::*;

        let delta_vec = _mm256_set1_ps(lut_delta);
        let sum_vl_vec = _mm256_set1_ps(lut_sum_vl);
        let g_add_vec = _mm256_set1_ps(g_add);
        let g_error_vec = _mm256_set1_ps(g_error);
        let k1x_sum_q_vec = _mm256_set1_ps(k1x_sum_q);

        // Process 32 elements in 4 iterations (8 f32 per iteration)
        for i in (0..FASTSCAN_BATCH_SIZE).step_by(8) {
            // Load i32 accumulators and convert to f32
            let accu_i32 = _mm256_loadu_si256(accu_res[i..].as_ptr() as *const __m256i);
            let accu_f32 = _mm256_cvtepi32_ps(accu_i32);

            // ip_x0_qr = delta * accu + sum_vl
            let ip_vec = _mm256_fmadd_ps(delta_vec, accu_f32, sum_vl_vec);
            _mm256_storeu_ps(&mut ip_x0_qr[i], ip_vec);

            // Load batch parameters
            let f_add_vec = _mm256_loadu_ps(&batch_f_add[i]);
            let f_rescale_vec = _mm256_loadu_ps(&batch_f_rescale[i]);
            let f_error_vec = _mm256_loadu_ps(&batch_f_error[i]);

            // est_distance = f_add + g_add + f_rescale * (ip_x0_qr + k1x_sum_q)
            let ip_plus_k1x = _mm256_add_ps(ip_vec, k1x_sum_q_vec);
            let rescale_term = _mm256_mul_ps(f_rescale_vec, ip_plus_k1x);
            let est_vec = _mm256_add_ps(f_add_vec, g_add_vec);
            let est_vec = _mm256_add_ps(est_vec, rescale_term);
            _mm256_storeu_ps(&mut est_distance[i], est_vec);

            // lower_bound = est_distance - f_error * g_error
            let error_term = _mm256_mul_ps(f_error_vec, g_error_vec);
            let lower_vec = _mm256_sub_ps(est_vec, error_term);
            _mm256_storeu_ps(&mut lower_bound[i], lower_vec);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compaction_lane_matches_full_batch_unpack() {
        for dim in [16, 64, 128, 768, 1024, 1536] {
            let dim_bytes = dim / 8;
            let mut batch = vec![0; FASTSCAN_BATCH_SIZE * dim_bytes];
            let mut reference = vec![0; dim];
            let mut selected = vec![0; dim];
            let mut seed = 0xbd56_147e_a442_1793u64 ^ dim as u64;
            for row_count in 1..=FASTSCAN_BATCH_SIZE {
                let codes: Vec<_> = (0..row_count * dim_bytes)
                    .map(|_| {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        seed as u8
                    })
                    .collect();
                pack_codes(&codes, row_count, dim_bytes, &mut batch);
                for lane in 0..FASTSCAN_BATCH_SIZE {
                    unpack_single_vector(&batch, lane, dim_bytes, &mut reference);
                    unpack_fastscan_lane(&batch, lane, dim_bytes, &mut selected);
                    assert_eq!(
                        selected, reference,
                        "{dim} dimensions, {row_count} rows, lane {lane}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_pack_unpack_binary_code() {
        let dim: usize = 32;
        let binary_code: Vec<u8> = (0..dim).map(|i| (i % 2) as u8).collect();
        let mut packed = vec![0u8; dim.div_ceil(8)];
        let mut unpacked = vec![0u8; dim];

        pack_binary_code(&binary_code, &mut packed, dim);
        unpack_binary_code(&packed, &mut unpacked, dim);

        assert_eq!(binary_code, unpacked);
    }

    #[test]
    fn test_pack_unpack_ex_code_2bit() {
        let dim: usize = 32;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 4) as u16).collect();
        let mut packed = vec![0u8; (dim * 2).div_ceil(8)];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code(&ex_code, &mut packed, dim, 2);
        unpack_ex_code(&packed, &mut unpacked, dim, 2);

        assert_eq!(ex_code, unpacked);
    }

    #[test]
    fn test_pack_unpack_ex_code_4bit() {
        let dim: usize = 32;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 16) as u16).collect();
        let mut packed = vec![0u8; (dim * 4).div_ceil(8)];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code(&ex_code, &mut packed, dim, 4);
        unpack_ex_code(&packed, &mut unpacked, dim, 4);

        assert_eq!(ex_code, unpacked);
    }

    #[test]
    fn test_ip_packed_ex2_vs_unpacked() {
        let padded_dim = 960; // GIST dimension

        // Create test ex_code (2-bit values: 0-3)
        let ex_code: Vec<u16> = (0..padded_dim).map(|i| (i % 4) as u16).collect();

        // Create test query
        let query: Vec<f32> = (0..padded_dim).map(|i| (i as f32) * 0.01).collect();

        // Pack ex_code using C++-compatible format
        let mut packed = vec![0u8; padded_dim / 16 * 4];
        pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, padded_dim);

        // Method 1: Packed dot product (new)
        let result_packed = ip_packed_ex2_f32(&query, &packed, padded_dim);

        // Method 2: Unpacked dot product (reference)
        let result_unpacked = dot_u16_f32(&ex_code, &query);

        println!("Packed result:   {}", result_packed);
        println!("Unpacked result: {}", result_unpacked);
        println!(
            "Difference:      {}",
            (result_packed - result_unpacked).abs()
        );

        // Different SIMD reduction orders accumulate f32 rounding differently;
        // require a relative error appropriate for f32 rather than an absolute
        // 0.1, which is too strict for a ~1.5e5 sum.
        let tolerance = 1e-5 * result_unpacked.abs().max(1.0);
        assert!(
            (result_packed - result_unpacked).abs() <= tolerance,
            "Packed and unpacked results differ: {} vs {} (tolerance {})",
            result_packed,
            result_unpacked,
            tolerance
        );
    }

    /// Minimal test to verify scalar accumulate_batch produces correct results
    /// This test directly checks that pack_codes + accumulate_batch_scalar gives
    /// the same result as manual LUT lookup
    #[test]
    fn test_scalar_accumulate_batch_correctness() {
        // Create a simple test case with known values
        let dim = 64; // 8 bytes = 16 codebooks
        let dim_bytes = dim / 8;

        // Create a simple binary code for one vector
        // Set some bits to 1 to have non-zero codes
        let mut binary_code = vec![0u8; dim];
        binary_code[0] = 1; // dim 0
        binary_code[3] = 1; // dim 3
        binary_code[8] = 1; // dim 8
        binary_code[15] = 1; // dim 15

        // Pack binary code
        let mut binary_packed = vec![0u8; dim_bytes];
        pack_binary_code(&binary_code, &mut binary_packed, dim);

        // Pack into FastScan format (single vector, padded to 32)
        let mut packed_codes = vec![0u8; 32 * dim_bytes];
        pack_codes(&binary_packed, 1, dim_bytes, &mut packed_codes);

        // Create a simple LUT (all 1s for easy verification)
        // Each codebook has 16 entries
        let num_codebooks = dim / 4;
        let lut_size = num_codebooks * 16;
        let mut lut = vec![0i8; lut_size];

        // Set specific LUT values so we know what to expect
        // For codebook 0 (dims 0-3), binary_code = [1,0,0,1] = 9 (MSB-first)
        // For codebook 1 (dims 4-7), binary_code = [0,0,0,0] = 0
        // For codebook 2 (dims 8-11), binary_code = [1,0,0,0] = 8
        // For codebook 3 (dims 12-15), binary_code = [0,0,0,1] = 1
        // ...rest are 0

        // code 9 = binary_code[0]*8 + binary_code[1]*4 + binary_code[2]*2 + binary_code[3]
        //        = 1*8 + 0 + 0 + 1 = 9 ✓
        // code 8 for codebook 2 = 1*8 + 0 + 0 + 0 = 8 ✓
        // code 1 for codebook 3 = 0 + 0 + 0 + 1 = 1 ✓

        lut[9] = 10; // Codebook 0, code 9
        lut[16] = 20; // Codebook 1, code 0
        lut[2 * 16 + 8] = 30; // Codebook 2, code 8
        lut[3 * 16 + 1] = 40; // Codebook 3, code 1
        // Rest are 0

        // Expected sum for vector 0: 10 + 20 + 30 + 40 = 100
        let expected_sum = 100i32;

        // Run scalar accumulation
        let mut results = [0u16; FASTSCAN_BATCH_SIZE];
        accumulate_batch_scalar(&packed_codes, &lut, dim, &mut results);

        let actual_sum = results[0] as i16 as i32;
        println!(
            "test_scalar_accumulate_batch_correctness: expected={}, actual={}",
            expected_sum, actual_sum
        );

        assert_eq!(
            actual_sum, expected_sum,
            "Scalar accumulate_batch result mismatch: expected {}, got {}",
            expected_sum, actual_sum
        );
    }

    #[test]
    fn test_ip_packed_ex6_vs_unpacked() {
        let padded_dim = 960; // GIST dimension

        // Create test ex_code (6-bit values: 0-63)
        let ex_code: Vec<u16> = (0..padded_dim).map(|i| (i % 64) as u16).collect();

        // Create test query
        let query: Vec<f32> = (0..padded_dim).map(|i| (i as f32) * 0.01).collect();

        // Pack ex_code using C++-compatible format
        let mut packed = vec![0u8; padded_dim / 16 * 12];
        pack_ex_code_6bit_cpp_compat(&ex_code, &mut packed, padded_dim);

        // Method 1: Packed dot product (new)
        let result_packed = ip_packed_ex6_f32(&query, &packed, padded_dim);

        // Method 2: Unpacked dot product (reference)
        let result_unpacked = dot_u16_f32(&ex_code, &query);

        println!("Packed result:   {}", result_packed);
        println!("Unpacked result: {}", result_unpacked);
        println!(
            "Difference:      {}",
            (result_packed - result_unpacked).abs()
        );

        // Different SIMD reduction orders accumulate f32 rounding differently;
        // require a relative error appropriate for f32 rather than an absolute
        // 0.1, which is too strict for a ~1.5e5 sum.
        let tolerance = 1e-5 * result_unpacked.abs().max(1.0);
        assert!(
            (result_packed - result_unpacked).abs() <= tolerance,
            "Packed and unpacked results differ: {} vs {} (tolerance {})",
            result_packed,
            result_unpacked,
            tolerance
        );
    }
}

// ============================================================================
// C++-Compatible Packing Functions (SIMD-Optimized Format)
// ============================================================================
// These functions implement the same packing format as C++ RaBitQ Library,
// enabling direct SIMD operations on packed data without unpacking.
// Reference: C++ pack_excode.hpp (rabitqlib::quant::rabitq_impl::ex_bits)

/// Pack 1-bit ex-codes in C++-compatible format
/// Reference: C++ pack_excode.hpp:13-30 (packing_1bit_excode)
///
/// Packs 16 1-bit codes into 2 bytes (uint16) with simple bit positions.
/// - code[0] → bit 0
/// - code[1] → bit 1
/// - ...
/// - code[15] → bit 15
///
/// This is the simplest packing format, used for binary-only RaBitQ (ex_bits=0).
///
/// # Arguments
/// * `ex_code` - Input extended codes (u16 per element, only bit 0 used)
/// * `packed` - Output buffer for packed data (dim / 16 * 2 bytes)
/// * `dim` - Dimension (must be multiple of 16)
///
/// # Panics
/// Panics if dim is not a multiple of 16
pub fn pack_ex_code_1bit_cpp_compat(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    debug_assert_eq!(ex_code.len(), dim);
    debug_assert_eq!(dim % 16, 0, "dim must be multiple of 16 for 1-bit");
    debug_assert_eq!(packed.len(), dim / 16 * 2);

    let mut ex_idx = 0;
    let mut packed_idx = 0;

    while ex_idx < dim {
        // Pack 16 1-bit codes into uint16
        let mut code: u16 = 0;
        for i in 0..16 {
            code |= (ex_code[ex_idx + i] & 0x1) << i;
        }

        // Write as 2 bytes (little-endian)
        packed[packed_idx..packed_idx + 2].copy_from_slice(&code.to_le_bytes());

        ex_idx += 16;
        packed_idx += 2;
    }
}

/// Unpack 1-bit ex-codes from C++-compatible format
/// Reverse operation of pack_ex_code_1bit_cpp_compat
///
/// # Arguments
/// * `packed` - Input packed data (dim / 16 * 2 bytes)
/// * `ex_code` - Output buffer for unpacked codes (dim elements)
/// * `dim` - Dimension (must be multiple of 16)
#[allow(dead_code)]
pub fn unpack_ex_code_1bit_cpp_compat(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    debug_assert_eq!(ex_code.len(), dim);
    debug_assert_eq!(dim % 16, 0, "dim must be multiple of 16 for 1-bit");
    debug_assert_eq!(packed.len(), dim / 16 * 2);

    let mut ex_idx = 0;
    let mut packed_idx = 0;

    while ex_idx < dim {
        // Read 2 bytes as u16 (little-endian)
        let code = u16::from_le_bytes([packed[packed_idx], packed[packed_idx + 1]]);

        // Extract 16 1-bit codes
        for i in 0..16 {
            ex_code[ex_idx + i] = (code >> i) & 0x1;
        }

        ex_idx += 16;
        packed_idx += 2;
    }
}

/// Pack 2-bit ex-codes in C++-compatible format
/// Reference: C++ pack_excode.hpp:32-54 (packing_2bit_excode)
///
/// Packs 16 2-bit codes into 4 bytes (int32) with interleaved layout optimized for SIMD extraction.
/// The packing uses a special bit arrangement where codes are interleaved across bytes:
/// - byte 0: codes 0, 4, 8, 12 (each 2 bits)
/// - byte 1: codes 1, 5, 9, 13
/// - byte 2: codes 2, 6, 10, 14
/// - byte 3: codes 3, 7, 11, 15
///
/// This layout allows efficient SIMD unpacking using shifts and masks.
///
/// # Arguments
/// * `ex_code` - Input extended codes (u16 per element, only lower 2 bits used)
/// * `packed` - Output buffer for packed data (dim / 16 * 4 bytes)
/// * `dim` - Dimension (must be multiple of 16)
///
/// # Panics
/// Panics if dim is not a multiple of 16
pub fn pack_ex_code_2bit_cpp_compat(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    debug_assert_eq!(ex_code.len(), dim);
    debug_assert_eq!(dim % 16, 0, "dim must be multiple of 16 for 2-bit");
    debug_assert_eq!(packed.len(), dim / 16 * 4);

    let mut ex_idx = 0;
    let mut packed_idx = 0;

    while ex_idx < dim {
        // Load 16 codes (only lower 2 bits are used)
        let codes: [u16; 16] = [
            ex_code[ex_idx] & 0x3,
            ex_code[ex_idx + 1] & 0x3,
            ex_code[ex_idx + 2] & 0x3,
            ex_code[ex_idx + 3] & 0x3,
            ex_code[ex_idx + 4] & 0x3,
            ex_code[ex_idx + 5] & 0x3,
            ex_code[ex_idx + 6] & 0x3,
            ex_code[ex_idx + 7] & 0x3,
            ex_code[ex_idx + 8] & 0x3,
            ex_code[ex_idx + 9] & 0x3,
            ex_code[ex_idx + 10] & 0x3,
            ex_code[ex_idx + 11] & 0x3,
            ex_code[ex_idx + 12] & 0x3,
            ex_code[ex_idx + 13] & 0x3,
            ex_code[ex_idx + 14] & 0x3,
            ex_code[ex_idx + 15] & 0x3,
        ];

        // Simulate C++ int32 loads by grouping 4 codes into u32
        // In C++: int32_t code0 = *reinterpret_cast<const int32_t*>(o_raw);
        // This reads 4 bytes where each byte's lower 2 bits contain a code
        let code0: u32 = codes[0] as u32
            | ((codes[1] as u32) << 8)
            | ((codes[2] as u32) << 16)
            | ((codes[3] as u32) << 24);
        let code1: u32 = codes[4] as u32
            | ((codes[5] as u32) << 8)
            | ((codes[6] as u32) << 16)
            | ((codes[7] as u32) << 24);
        let code2: u32 = codes[8] as u32
            | ((codes[9] as u32) << 8)
            | ((codes[10] as u32) << 16)
            | ((codes[11] as u32) << 24);
        let code3: u32 = codes[12] as u32
            | ((codes[13] as u32) << 8)
            | ((codes[14] as u32) << 16)
            | ((codes[15] as u32) << 24);

        // Combine with C++ bit arrangement: compact = (code3 << 6) | (code2 << 4) | (code1 << 2) | code0
        // This creates an interleaved pattern where:
        // - bits 0-1, 8-9, 16-17, 24-25: from code0 (codes 0,1,2,3)
        // - bits 2-3, 10-11, 18-19, 26-27: from code1 (codes 4,5,6,7)
        // - bits 4-5, 12-13, 20-21, 28-29: from code2 (codes 8,9,10,11)
        // - bits 6-7, 14-15, 22-23, 30-31: from code3 (codes 12,13,14,15)
        let compact: u32 = (code3 << 6) | (code2 << 4) | (code1 << 2) | code0;

        // Write as 4 bytes (little-endian)
        packed[packed_idx..packed_idx + 4].copy_from_slice(&compact.to_le_bytes());

        ex_idx += 16;
        packed_idx += 4;
    }
}

/// Unpack 2-bit ex-codes from C++-compatible format
/// Reverse operation of pack_ex_code_2bit_cpp_compat
///
/// # Arguments
/// * `packed` - Input packed data (dim / 16 * 4 bytes)
/// * `ex_code` - Output buffer for unpacked codes (dim elements)
/// * `dim` - Dimension (must be multiple of 16)
#[allow(dead_code)]
pub fn unpack_ex_code_2bit_cpp_compat(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    debug_assert_eq!(ex_code.len(), dim);
    debug_assert_eq!(dim % 16, 0, "dim must be multiple of 16 for 2-bit");
    debug_assert_eq!(packed.len(), dim / 16 * 4);

    let mut ex_idx = 0;
    let mut packed_idx = 0;

    while ex_idx < dim {
        // Read 4 bytes as u32 (little-endian)
        let compact = u32::from_le_bytes([
            packed[packed_idx],
            packed[packed_idx + 1],
            packed[packed_idx + 2],
            packed[packed_idx + 3],
        ]);

        // Extract codes using the interleaved pattern
        // Each byte contains 4 codes (2 bits each)
        for i in 0..4 {
            let byte_offset = i * 8;
            // Extract 4 codes from this byte
            ex_code[ex_idx + i] = ((compact >> byte_offset) & 0x3) as u16; // codes 0,1,2,3
            ex_code[ex_idx + i + 4] = ((compact >> (byte_offset + 2)) & 0x3) as u16; // codes 4,5,6,7
            ex_code[ex_idx + i + 8] = ((compact >> (byte_offset + 4)) & 0x3) as u16; // codes 8,9,10,11
            ex_code[ex_idx + i + 12] = ((compact >> (byte_offset + 6)) & 0x3) as u16;
            // codes 12,13,14,15
        }

        ex_idx += 16;
        packed_idx += 4;
    }
}

/// Pack 6-bit ex-codes in C++-compatible format
/// Reference: C++ pack_excode.hpp:174-205 (packing_6bit_excode)
///
/// Packs 16 6-bit codes into 12 bytes by splitting each code into:
/// - Lower 4 bits → packed into 8 bytes (similar to 4-bit packing)
/// - Upper 2 bits → packed into 4 bytes (similar to 2-bit packing)
///
/// This split-packing strategy enables efficient SIMD extraction.
///
/// # Arguments
/// * `ex_code` - Input extended codes (u16 per element, only lower 6 bits used)
/// * `packed` - Output buffer for packed data (dim / 16 * 12 bytes)
/// * `dim` - Dimension (must be multiple of 16)
///
/// # Panics
/// Panics if dim is not a multiple of 16
pub fn pack_ex_code_6bit_cpp_compat(ex_code: &[u16], packed: &mut [u8], dim: usize) {
    debug_assert_eq!(ex_code.len(), dim);
    debug_assert_eq!(dim % 16, 0, "dim must be multiple of 16 for 6-bit");
    debug_assert_eq!(packed.len(), dim / 16 * 12);

    const MASK_4: u64 = 0x0f0f0f0f0f0f0f0f; // Extract lower 4 bits from each byte
    const MASK_2: u32 = 0x30303030; // Extract bits 4-5 from each byte (upper 2 bits of 6-bit code)

    let mut ex_idx = 0;
    let mut packed_idx = 0;

    while ex_idx < dim {
        // Extract the 16 codes
        let codes: [u16; 16] = [
            ex_code[ex_idx] & 0x3F,
            ex_code[ex_idx + 1] & 0x3F,
            ex_code[ex_idx + 2] & 0x3F,
            ex_code[ex_idx + 3] & 0x3F,
            ex_code[ex_idx + 4] & 0x3F,
            ex_code[ex_idx + 5] & 0x3F,
            ex_code[ex_idx + 6] & 0x3F,
            ex_code[ex_idx + 7] & 0x3F,
            ex_code[ex_idx + 8] & 0x3F,
            ex_code[ex_idx + 9] & 0x3F,
            ex_code[ex_idx + 10] & 0x3F,
            ex_code[ex_idx + 11] & 0x3F,
            ex_code[ex_idx + 12] & 0x3F,
            ex_code[ex_idx + 13] & 0x3F,
            ex_code[ex_idx + 14] & 0x3F,
            ex_code[ex_idx + 15] & 0x3F,
        ];

        // ===== Part 1: Pack lower 4 bits (8 bytes) =====
        // Simulate C++ int64 loads for codes 0-7 and 8-15
        let code4_0: u64 = codes[0] as u64
            | ((codes[1] as u64) << 8)
            | ((codes[2] as u64) << 16)
            | ((codes[3] as u64) << 24)
            | ((codes[4] as u64) << 32)
            | ((codes[5] as u64) << 40)
            | ((codes[6] as u64) << 48)
            | ((codes[7] as u64) << 56);

        let code4_1: u64 = codes[8] as u64
            | ((codes[9] as u64) << 8)
            | ((codes[10] as u64) << 16)
            | ((codes[11] as u64) << 24)
            | ((codes[12] as u64) << 32)
            | ((codes[13] as u64) << 40)
            | ((codes[14] as u64) << 48)
            | ((codes[15] as u64) << 56);

        // Pack lower 4 bits: compact4 = ((code4_1 & MASK_4) << 4) | (code4_0 & MASK_4)
        let compact4 = ((code4_1 & MASK_4) << 4) | (code4_0 & MASK_4);

        // Write 8 bytes
        packed[packed_idx..packed_idx + 8].copy_from_slice(&compact4.to_le_bytes());
        packed_idx += 8;

        // ===== Part 2: Pack upper 2 bits (4 bytes) =====
        // These are bits 4-5 of each 6-bit code (at bit positions 4-5 in the byte)
        let code2_0: u32 = codes[0] as u32
            | ((codes[1] as u32) << 8)
            | ((codes[2] as u32) << 16)
            | ((codes[3] as u32) << 24);

        let code2_1: u32 = codes[4] as u32
            | ((codes[5] as u32) << 8)
            | ((codes[6] as u32) << 16)
            | ((codes[7] as u32) << 24);

        let code2_2: u32 = codes[8] as u32
            | ((codes[9] as u32) << 8)
            | ((codes[10] as u32) << 16)
            | ((codes[11] as u32) << 24);

        let code2_3: u32 = codes[12] as u32
            | ((codes[13] as u32) << 8)
            | ((codes[14] as u32) << 16)
            | ((codes[15] as u32) << 24);

        // Pack upper 2 bits (bits 4-5):
        // compact2 = ((code2_3 & MASK_2) << 2) | (code2_2 & MASK_2) | ((code2_1 & MASK_2) >> 2) | ((code2_0 & MASK_2) >> 4)
        let compact2 = ((code2_3 & MASK_2) << 2)
            | (code2_2 & MASK_2)
            | ((code2_1 & MASK_2) >> 2)
            | ((code2_0 & MASK_2) >> 4);

        // Write 4 bytes
        packed[packed_idx..packed_idx + 4].copy_from_slice(&compact2.to_le_bytes());
        packed_idx += 4;

        ex_idx += 16;
    }
}

/// Unpack 6-bit ex-codes from C++-compatible format
/// Reverse operation of pack_ex_code_6bit_cpp_compat
///
/// # Arguments
/// * `packed` - Input packed data (dim / 16 * 12 bytes)
/// * `ex_code` - Output buffer for unpacked codes (dim elements)
/// * `dim` - Dimension (must be multiple of 16)
#[allow(dead_code)]
pub fn unpack_ex_code_6bit_cpp_compat(packed: &[u8], ex_code: &mut [u16], dim: usize) {
    debug_assert_eq!(ex_code.len(), dim);
    debug_assert_eq!(dim % 16, 0, "dim must be multiple of 16 for 6-bit");
    debug_assert_eq!(packed.len(), dim / 16 * 12);

    let mut ex_idx = 0;
    let mut packed_idx = 0;

    while ex_idx < dim {
        // Read 8 bytes containing lower 4 bits
        let compact4 = u64::from_le_bytes([
            packed[packed_idx],
            packed[packed_idx + 1],
            packed[packed_idx + 2],
            packed[packed_idx + 3],
            packed[packed_idx + 4],
            packed[packed_idx + 5],
            packed[packed_idx + 6],
            packed[packed_idx + 7],
        ]);
        packed_idx += 8;

        // Read 4 bytes containing upper 2 bits
        let compact2 = u32::from_le_bytes([
            packed[packed_idx],
            packed[packed_idx + 1],
            packed[packed_idx + 2],
            packed[packed_idx + 3],
        ]);
        packed_idx += 4;

        // Extract lower 4 bits for all 16 codes
        let mut lower_4bits = [0u16; 16];
        for i in 0..8 {
            let byte_offset = i * 8;
            // Even codes (0, 2, 4, ..., 14) are in lower nibbles
            lower_4bits[i] = ((compact4 >> byte_offset) & 0x0F) as u16;
            // Odd codes (1, 3, 5, ..., 15) are in upper nibbles
            lower_4bits[i + 8] = ((compact4 >> (byte_offset + 4)) & 0x0F) as u16;
        }

        // Extract upper 2 bits for all 16 codes
        // The compact2 layout is identical to 2-bit packing (interleaved pattern)
        let mut upper_2bits = [0u16; 16];
        for i in 0..4 {
            let byte_offset = i * 8;
            // Extract 4 groups of 2-bit values from each byte
            upper_2bits[i] = ((compact2 >> byte_offset) & 0x3) as u16; // codes 0,1,2,3
            upper_2bits[i + 4] = ((compact2 >> (byte_offset + 2)) & 0x3) as u16; // codes 4,5,6,7
            upper_2bits[i + 8] = ((compact2 >> (byte_offset + 4)) & 0x3) as u16; // codes 8,9,10,11
            upper_2bits[i + 12] = ((compact2 >> (byte_offset + 6)) & 0x3) as u16;
            // codes 12,13,14,15
        }

        // Combine lower 4 bits and upper 2 bits to form 6-bit codes
        for i in 0..16 {
            ex_code[ex_idx + i] = lower_4bits[i] | (upper_2bits[i] << 4);
        }

        ex_idx += 16;
    }
}

#[cfg(test)]
mod cpp_compat_tests {
    use super::*;

    // ===== 1-bit packing tests =====

    #[test]
    fn test_pack_unpack_1bit_roundtrip() {
        // Test roundtrip: pack then unpack should recover original data
        let dim = 32;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 2) as u16).collect();
        let mut packed = vec![0u8; dim / 16 * 2];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code_1bit_cpp_compat(&ex_code, &mut packed, dim);
        unpack_ex_code_1bit_cpp_compat(&packed, &mut unpacked, dim);

        assert_eq!(ex_code, unpacked, "1-bit roundtrip failed");
    }

    #[test]
    fn test_pack_1bit_alternating_pattern() {
        // Test alternating 0, 1, 0, 1, ... pattern
        let dim = 16;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 2) as u16).collect();
        let mut packed = vec![0u8; 2];

        pack_ex_code_1bit_cpp_compat(&ex_code, &mut packed, dim);

        // Pattern: 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1
        // Bits: bit 0 = 0, bit 1 = 1, bit 2 = 0, bit 3 = 1, ...
        // This gives: 0b1010101010101010 = 0xAAAA
        let expected = 0xAAAAu16.to_le_bytes();
        assert_eq!(
            packed, expected,
            "1-bit alternating pattern mismatch. Got {:02x?}, expected {:02x?}",
            packed, expected
        );
    }

    #[test]
    fn test_pack_1bit_all_zeros() {
        let dim = 16;
        let ex_code = vec![0u16; dim];
        let mut packed = vec![0u8; 2];

        pack_ex_code_1bit_cpp_compat(&ex_code, &mut packed, dim);

        assert_eq!(packed, [0x00, 0x00]);
    }

    #[test]
    fn test_pack_1bit_all_ones() {
        let dim = 16;
        let ex_code = vec![1u16; dim];
        let mut packed = vec![0u8; 2];

        pack_ex_code_1bit_cpp_compat(&ex_code, &mut packed, dim);

        // All bits set = 0xFFFF
        assert_eq!(packed, [0xFF, 0xFF]);
    }

    #[test]
    fn test_pack_1bit_specific_pattern() {
        // Test specific bit pattern: first 8 are 1, last 8 are 0
        let dim = 16;
        let mut ex_code = vec![0u16; dim];
        for item in ex_code.iter_mut().take(8) {
            *item = 1;
        }
        let mut packed = vec![0u8; 2];

        pack_ex_code_1bit_cpp_compat(&ex_code, &mut packed, dim);

        // Bits 0-7 set, bits 8-15 clear = 0x00FF
        let expected = 0x00FFu16.to_le_bytes();
        assert_eq!(packed, expected);
    }

    #[test]
    fn test_pack_1bit_large_dimension() {
        // Test with GIST dimension (960)
        let dim = 960;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 2) as u16).collect();
        let mut packed = vec![0u8; dim / 16 * 2];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code_1bit_cpp_compat(&ex_code, &mut packed, dim);
        unpack_ex_code_1bit_cpp_compat(&packed, &mut unpacked, dim);

        assert_eq!(ex_code, unpacked, "1-bit large dimension roundtrip failed");
    }

    // ===== 2-bit packing tests =====

    #[test]
    fn test_pack_unpack_2bit_roundtrip() {
        // Test roundtrip: pack then unpack should recover original data
        let dim = 32;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 4) as u16).collect();
        let mut packed = vec![0u8; dim / 16 * 4];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, dim);
        unpack_ex_code_2bit_cpp_compat(&packed, &mut unpacked, dim);

        assert_eq!(
            ex_code, unpacked,
            "Roundtrip failed: pack/unpack doesn't preserve data"
        );
    }

    #[test]
    fn test_pack_2bit_specific_pattern() {
        // Test specific bit pattern to verify C++ compatibility
        // Pattern: [0, 1, 2, 3, 0, 1, 2, 3, ...]
        let dim = 16;
        let ex_code: Vec<u16> = vec![0, 1, 2, 3, 0, 1, 2, 3, 0, 1, 2, 3, 0, 1, 2, 3];
        let mut packed = vec![0u8; 4];

        pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, dim);

        // Verify interleaved packing format
        // According to C++ logic:
        // code0 = 0 | (1<<8) | (2<<16) | (3<<24) = 0x03020100
        // code1 = 0 | (1<<8) | (2<<16) | (3<<24) = 0x03020100
        // code2 = 0 | (1<<8) | (2<<16) | (3<<24) = 0x03020100
        // code3 = 0 | (1<<8) | (2<<16) | (3<<24) = 0x03020100
        //
        // compact = (code3 << 6) | (code2 << 4) | (code1 << 2) | code0
        //
        // Let's work through this:
        // code0 = 0x03020100, lower 2 bits of each byte: 0x00, 0x01, 0x02, 0x03
        //   bits 0-1: 0b00, bits 8-9: 0b01, bits 16-17: 0b10, bits 24-25: 0b11
        //
        // code1 << 2 (same pattern shifted by 2):
        //   bits 2-3: 0b00, bits 10-11: 0b01, bits 18-19: 0b10, bits 26-27: 0b11
        //
        // code2 << 4:
        //   bits 4-5: 0b00, bits 12-13: 0b01, bits 20-21: 0b10, bits 28-29: 0b11
        //
        // code3 << 6:
        //   bits 6-7: 0b00, bits 14-15: 0b01, bits 22-23: 0b10, bits 30-31: 0b11
        //
        // Combining:
        // byte 0 (bits 0-7):   0b00_00_00_00 = 0x00
        // byte 1 (bits 8-15):  0b01_01_01_01 = 0x55
        // byte 2 (bits 16-23): 0b10_10_10_10 = 0xAA
        // byte 3 (bits 24-31): 0b11_11_11_11 = 0xFF

        let expected = [0x00, 0x55, 0xAA, 0xFF];
        assert_eq!(
            packed, expected,
            "Packing format doesn't match expected C++ output. Got {:02x?}, expected {:02x?}",
            packed, expected
        );
    }

    #[test]
    fn test_pack_2bit_all_zeros() {
        let dim = 16;
        let ex_code = vec![0u16; dim];
        let mut packed = vec![0u8; 4];

        pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, dim);

        assert_eq!(packed, [0x00, 0x00, 0x00, 0x00]);
    }

    #[test]
    fn test_pack_2bit_all_threes() {
        let dim = 16;
        let ex_code = vec![3u16; dim];
        let mut packed = vec![0u8; 4];

        pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, dim);

        // All codes are 0b11, so every 2-bit position should be 0b11
        // This gives 0xFF for all bytes
        assert_eq!(packed, [0xFF, 0xFF, 0xFF, 0xFF]);
    }

    #[test]
    fn test_pack_2bit_large_dimension() {
        // Test with realistic dimension (GIST: 960)
        let dim = 960;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 4) as u16).collect();
        let mut packed = vec![0u8; dim / 16 * 4];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, dim);
        unpack_ex_code_2bit_cpp_compat(&packed, &mut unpacked, dim);

        assert_eq!(ex_code, unpacked, "Large dimension roundtrip failed");
    }

    #[test]
    fn test_unpack_2bit_matches_manual_extraction() {
        // Manually create a packed buffer and verify unpacking
        let packed = [0b10010100u8, 0b11110000, 0x00, 0xFF];
        let mut unpacked = vec![0u16; 16];

        unpack_ex_code_2bit_cpp_compat(&packed, &mut unpacked, 16);

        // Manually verify a few positions
        // byte 0 = 0b10010100
        //   bits 0-1: 0b00 -> code 0 = 0
        //   bits 2-3: 0b01 -> code 4 = 1
        //   bits 4-5: 0b01 -> code 8 = 1
        //   bits 6-7: 0b10 -> code 12 = 2

        assert_eq!(unpacked[0], 0, "Code 0 mismatch");
        assert_eq!(unpacked[4], 1, "Code 4 mismatch");
        assert_eq!(unpacked[8], 1, "Code 8 mismatch");
        assert_eq!(unpacked[12], 2, "Code 12 mismatch");
    }

    #[test]
    fn test_pack_6bit_roundtrip() {
        // Test 6-bit packing roundtrip
        let dim = 32;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 64) as u16).collect();
        let mut packed = vec![0u8; dim / 16 * 12];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code_6bit_cpp_compat(&ex_code, &mut packed, dim);
        unpack_ex_code_6bit_cpp_compat(&packed, &mut unpacked, dim);

        assert_eq!(ex_code, unpacked, "6-bit roundtrip failed");
    }

    #[test]
    fn test_pack_6bit_specific_values() {
        // Test specific 6-bit values
        let dim = 16;
        // Pattern: 0, 15, 31, 47, 63, 0, 15, 31, 47, 63, ...
        let ex_code: Vec<u16> =
            vec![0, 15, 31, 47, 63, 0, 15, 31, 47, 63, 0, 15, 31, 47, 63, 0];
        let mut packed = vec![0u8; 12];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code_6bit_cpp_compat(&ex_code, &mut packed, dim);
        unpack_ex_code_6bit_cpp_compat(&packed, &mut unpacked, dim);

        assert_eq!(ex_code, unpacked, "6-bit specific values roundtrip failed");
    }

    #[test]
    fn test_pack_6bit_all_zeros() {
        let dim = 16;
        let ex_code = vec![0u16; dim];
        let mut packed = vec![0u8; 12];

        pack_ex_code_6bit_cpp_compat(&ex_code, &mut packed, dim);

        assert_eq!(packed, vec![0u8; 12]);
    }

    #[test]
    fn test_pack_6bit_all_max() {
        let dim = 16;
        let ex_code = vec![63u16; dim]; // 0b111111 = max 6-bit value
        let mut packed = vec![0u8; 12];

        pack_ex_code_6bit_cpp_compat(&ex_code, &mut packed, dim);

        // All bits should be set to 1
        assert_eq!(packed, vec![0xFFu8; 12]);
    }

    #[test]
    fn test_pack_6bit_large_dimension() {
        // Test with GIST dimension (960)
        let dim = 960;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 64) as u16).collect();
        let mut packed = vec![0u8; dim / 16 * 12];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code_6bit_cpp_compat(&ex_code, &mut packed, dim);
        unpack_ex_code_6bit_cpp_compat(&packed, &mut unpacked, dim);

        assert_eq!(ex_code, unpacked, "6-bit large dimension roundtrip failed");
    }

    // ===== SIMD dot product tests with C++ packing =====

    #[test]
    fn test_simd_2bit_simple_debug() {
        // Simple test with 16 elements to debug
        let dim = 16;
        let ex_code: Vec<u16> = vec![0, 1, 2, 3, 0, 1, 2, 3, 0, 1, 2, 3, 0, 1, 2, 3];
        let query: Vec<f32> = vec![1.0; 16];

        // Pack using C++ compatible format
        let mut packed = vec![0u8; 4];
        pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, dim);

        println!("Packed bytes: {:02x?}", packed);

        // Unpack to verify
        let mut unpacked = vec![0u16; 16];
        unpack_ex_code_2bit_cpp_compat(&packed, &mut unpacked, dim);
        println!("Unpacked: {:?}", unpacked);
        println!("Original: {:?}", ex_code);

        // Method 1: SIMD dot product
        let result_simd = ip_packed_ex2_f32(&query, &packed, dim);

        // Method 2: Reference
        let result_ref = dot_u16_f32(&ex_code, &query);

        println!("SIMD result:      {}", result_simd);
        println!("Reference result: {}", result_ref);

        assert_eq!(unpacked, ex_code, "Unpack doesn't match original");
        assert!((result_simd - result_ref).abs() < 0.01, "SIMD mismatch");
    }

    #[test]
    fn test_simd_2bit_vs_reference() {
        // Test that SIMD dot product with C++ packing matches reference
        let dim = 960;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 4) as u16).collect();
        let query: Vec<f32> = (0..dim).map(|i| (i as f32) * 0.01).collect();

        // Pack using C++ compatible format
        let mut packed = vec![0u8; dim / 16 * 4];
        pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, dim);

        // Method 1: SIMD dot product on packed data (using existing ip_packed_ex2_f32)
        let result_simd = ip_packed_ex2_f32(&query, &packed, dim);

        // Method 2: Reference (scalar dot product on unpacked data)
        let result_ref = dot_u16_f32(&ex_code, &query);

        println!("SIMD result:      {}", result_simd);
        println!("Reference result: {}", result_ref);
        println!("Difference:       {}", (result_simd - result_ref).abs());

        assert!(
            (result_simd - result_ref).abs() < 0.1,
            "SIMD 2-bit result differs from reference: {} vs {}",
            result_simd,
            result_ref
        );
    }

    #[test]
    fn test_simd_6bit_vs_reference() {
        // Test that SIMD dot product with C++ packing matches reference
        let dim = 960;
        let ex_code: Vec<u16> = (0..dim).map(|i| (i % 64) as u16).collect();
        let query: Vec<f32> = (0..dim).map(|i| (i as f32) * 0.01).collect();

        // Pack using C++ compatible format
        let mut packed = vec![0u8; dim / 16 * 12];
        pack_ex_code_6bit_cpp_compat(&ex_code, &mut packed, dim);

        // Method 1: SIMD dot product on packed data (using existing ip_packed_ex6_f32)
        let result_simd = ip_packed_ex6_f32(&query, &packed, dim);

        // Method 2: Reference (scalar dot product on unpacked data)
        let result_ref = dot_u16_f32(&ex_code, &query);

        println!("SIMD result:      {}", result_simd);
        println!("Reference result: {}", result_ref);
        println!("Difference:       {}", (result_simd - result_ref).abs());

        // Different SIMD reduction orders accumulate f32 rounding differently;
        // require a relative error appropriate for f32 rather than an absolute
        // 0.1, which is too strict for a ~1.5e5 sum.
        let tolerance = 1e-5 * result_ref.abs().max(1.0);
        assert!(
            (result_simd - result_ref).abs() <= tolerance,
            "SIMD 6-bit result differs from reference: {} vs {} (tolerance {})",
            result_simd,
            result_ref,
            tolerance
        );
    }
}

// ============================================================================
// Phase 3: Function Dispatch System
// ============================================================================

/// Function pointer type for ex-code inner product computation on packed data
///
/// This function type represents optimized SIMD inner product functions that
/// operate directly on C++-compatible packed ex-code data without unpacking.
///
/// # Arguments
/// * `query: &[f32]` - Rotated query vector (padded_dim elements)
/// * `packed_ex_code: &[u8]` - Packed ex-code data (C++-compatible format)
/// * `padded_dim: usize` - Padded dimension (must be multiple of 16)
///
/// # Returns
/// Inner product sum as f32
pub type ExIpFunc = fn(&[f32], &[u8], usize, usize) -> f32;

/// Inner product function for ex_bits=0 (binary-only RaBitQ)
///
/// When ex_bits=0, all ex-codes are zero, so the dot product is always 0.0
#[inline]
pub fn ip_packed_ex0_f32(
    _query: &[f32],
    _packed_ex_code: &[u8],
    _padded_dim: usize,
) -> f32 {
    0.0 // All ex-codes are zero when ex_bits=0
}

/// Select the appropriate ex-code inner product function based on ex_bits
///
/// This function returns a function pointer to the optimized SIMD inner product
/// implementation for the specified ex_bits configuration. The returned function
/// operates directly on C++-compatible packed data without unpacking overhead.
///
/// # Arguments
/// * `ex_bits` - Number of extra bits (0, 2, or 6)
///   - 0: Binary-only (1-bit total), returns constant 0.0
///   - 2: 3-bit total RaBitQ, uses `ip_packed_ex2_f32`
///   - 6: 7-bit total RaBitQ, uses `ip_packed_ex6_f32`
///
/// # Returns
/// Function pointer to the appropriate SIMD inner product function
///
/// # Panics
/// Panics if ex_bits is not 0, 2, or 6 (unsupported configurations)
///
/// # Example
/// ```ignore
/// use rabitq_rs::simd::{select_excode_ipfunc, pack_ex_code_2bit_cpp_compat};
///
/// let ex_bits = 2; // 3-bit total
/// let ip_func = select_excode_ipfunc(ex_bits);
///
/// // Use function pointer for dot product on packed data
/// let query = vec![1.0f32; 960];
/// let ex_code = vec![1u16; 960];
/// let mut packed = vec![0u8; 960 / 16 * 4];
/// pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, 960);
///
/// let result = ip_func(&query, &packed, 960);
/// assert!((result - 960.0).abs() < 1e-3);
/// ```
/// Generic ex-code inner product for widths without a dedicated kernel.
///
/// Decodes sixteen codes at a time from the contiguous little-endian bit
/// stream written by [`pack_ex_code`] and accumulates the dot product with
/// AVX-512 (or a portable scalar loop).  Total bits 2/4/5/6 map here; the
/// C++-layout kernels for ex_bits 2/6 stay on their specialized paths.
pub fn ip_packed_ex_generic_f32(
    query: &[f32],
    packed_ex_code: &[u8],
    padded_dim: usize,
    ex_bits: usize,
) -> f32 {
    debug_assert!((1..=8).contains(&ex_bits));
    debug_assert_eq!(query.len(), padded_dim);

    #[cfg(target_arch = "x86_64")]
    {
        if ex_bits == 8 {
            if is_x86_feature_detected!("avx512f") {
                return unsafe {
                    ip_generic_u8_avx512(query, packed_ex_code, padded_dim)
                };
            }
            if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
                return unsafe { ip_generic_u8_avx2(query, packed_ex_code, padded_dim) };
            }
        }
        if ex_bits == 1 {
            if is_x86_feature_detected!("avx512f") {
                return unsafe { ip_ex1_avx512(query, packed_ex_code, padded_dim) };
            }
            if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
                return unsafe { ip_ex1_avx2(query, packed_ex_code, padded_dim) };
            }
        }
        if ex_bits == 4 {
            if is_x86_feature_detected!("avx512f") {
                return unsafe { ip_ex4_avx512(query, packed_ex_code, padded_dim) };
            }
            if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
                return unsafe { ip_ex4_avx2(query, packed_ex_code, padded_dim) };
            }
        }
        if ex_bits <= 7 && is_x86_feature_detected!("avx512vbmi") {
            return unsafe {
                ip_generic_vbmi(query, packed_ex_code, padded_dim, ex_bits)
            };
        }
        // 16 codes of up to 5 bits fit in a 128-bit window plus offset.
        if ex_bits <= 7 && is_x86_feature_detected!("avx512f") {
            return unsafe {
                ip_generic_avx512(query, packed_ex_code, padded_dim, ex_bits)
            };
        }
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            return unsafe {
                ip_generic_avx2(query, packed_ex_code, padded_dim, ex_bits)
            };
        }
    }
    ip_generic_scalar(query, packed_ex_code, padded_dim, ex_bits)
}

#[inline]
fn packed_window(packed: &[u8], byte: usize) -> u128 {
    let mut buf = [0u8; 16];
    if byte < packed.len() {
        let end = (byte + 16).min(packed.len());
        buf[..end - byte].copy_from_slice(&packed[byte..end]);
    }
    u128::from_le_bytes(buf)
}

#[inline]
fn read_u64_window(packed: &[u8], byte: usize) -> u64 {
    let mut buf = [0u8; 8];
    if byte < packed.len() {
        let end = (byte + 8).min(packed.len());
        buf[..end - byte].copy_from_slice(&packed[byte..end]);
    }
    u64::from_le_bytes(buf)
}

fn ip_generic_scalar(
    query: &[f32],
    packed: &[u8],
    padded_dim: usize,
    ex_bits: usize,
) -> f32 {
    let mut sum = 0.0f32;
    for (i, &q) in query.iter().enumerate().take(padded_dim) {
        sum += q * read_bits_lsb(packed, i * ex_bits, ex_bits) as f32;
    }
    sum
}

/// AVX-512 VBMI kernel: 64 dims per iteration.
///
/// Eight codes of up to seven bits always occupy a whole number of bytes
/// (`8 * ex_bits` bits = `ex_bits` bytes), so each 64-bit word at a `ex_bits`
/// byte stride holds exactly eight codes.  `vpmultishiftqb` extracts them
/// with one instruction per 64 dims.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vbmi,avx2,fma")]
unsafe fn ip_generic_vbmi(
    query: &[f32],
    packed: &[u8],
    padded_dim: usize,
    ex_bits: usize,
) -> f32 {
    use std::arch::x86_64::{
        __m128i, __m512i, _mm_loadu_si128, _mm512_and_si512, _mm512_cvtepi32_ps,
        _mm512_cvtepu8_epi32, _mm512_fmadd_ps, _mm512_loadu_ps, _mm512_loadu_si512,
        _mm512_multishift_epi64_epi8, _mm512_reduce_add_ps, _mm512_set1_epi8,
        _mm512_setzero_ps,
    };

    let mut control = [0i8; 64];
    for lane in 0..8 {
        for j in 0..8 {
            control[lane * 8 + j] = (j * ex_bits) as i8;
        }
    }
    let control = _mm512_loadu_si512(control.as_ptr() as *const __m512i);
    let code_mask = _mm512_set1_epi8(((1u16 << ex_bits) - 1) as i8);

    let mut acc = _mm512_setzero_ps();
    let mut dim = 0usize;
    let mut byte = 0usize;
    while dim + 64 <= padded_dim {
        let mut words = [0u64; 8];
        for (k, word) in words.iter_mut().enumerate() {
            *word = read_u64_window(packed, byte + k * ex_bits);
        }
        let data = _mm512_loadu_si512(words.as_ptr() as *const __m512i);
        let shifted = _mm512_multishift_epi64_epi8(control, data);
        let codes = _mm512_and_si512(shifted, code_mask);

        let bytes = &codes as *const __m512i as *const u8;
        for chunk in 0..4 {
            let packed_codes = _mm_loadu_si128(bytes.add(chunk * 16) as *const __m128i);
            let ints = _mm512_cvtepu8_epi32(packed_codes);
            let floats = _mm512_cvtepi32_ps(ints);
            let query_vec = _mm512_loadu_ps(query.as_ptr().add(dim + chunk * 16));
            acc = _mm512_fmadd_ps(floats, query_vec, acc);
        }
        dim += 64;
        byte += 8 * ex_bits;
    }

    let mut sum = _mm512_reduce_add_ps(acc);
    while dim < padded_dim {
        sum += query[dim] * read_bits_lsb(packed, dim * ex_bits, ex_bits) as f32;
        dim += 1;
    }
    sum
}

/// 1-bit codes: 64 dims per iteration, bit masks become 0/1 floats.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx2,fma")]
unsafe fn ip_ex1_avx512(query: &[f32], packed: &[u8], dim: usize) -> f32 {
    use std::arch::x86_64::{
        _mm512_fmadd_ps, _mm512_loadu_ps, _mm512_maskz_mov_ps, _mm512_reduce_add_ps,
        _mm512_set1_ps, _mm512_setzero_ps,
    };

    let mut acc = _mm512_setzero_ps();
    let mut i = 0usize;
    while i + 64 <= dim {
        let word = read_u64_window(packed, i / 8);
        for group in 0..4 {
            let mask = ((word >> (group * 16)) & 0xFFFF) as u16;
            let ones = _mm512_maskz_mov_ps(mask, _mm512_set1_ps(1.0));
            let query_vec = _mm512_loadu_ps(query.as_ptr().add(i + group * 16));
            acc = _mm512_fmadd_ps(ones, query_vec, acc);
        }
        i += 64;
    }
    let mut sum = _mm512_reduce_add_ps(acc);
    while i < dim {
        if (packed[i / 8] >> (i % 8)) & 1 == 1 {
            sum += query[i];
        }
        i += 1;
    }
    sum
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn ip_ex1_avx2(query: &[f32], packed: &[u8], dim: usize) -> f32 {
    use std::arch::x86_64::{
        _mm_add_ps, _mm_cvtss_f32, _mm_hadd_ps, _mm256_castps256_ps128,
        _mm256_extractf128_ps, _mm256_fmadd_ps, _mm256_loadu_ps, _mm256_setzero_ps,
    };

    let mut acc = _mm256_setzero_ps();
    let mut values = [0f32; 8];
    let mut i = 0usize;
    while i + 8 <= dim {
        let byte = packed[i / 8];
        for (lane, value) in values.iter_mut().enumerate() {
            *value = ((byte >> lane) & 1) as f32;
        }
        let bits = _mm256_loadu_ps(values.as_ptr());
        let query_vec = _mm256_loadu_ps(query.as_ptr().add(i));
        acc = _mm256_fmadd_ps(bits, query_vec, acc);
        i += 8;
    }
    let pair = _mm_add_ps(_mm256_castps256_ps128(acc), _mm256_extractf128_ps(acc, 1));
    let pair = _mm_hadd_ps(pair, pair);
    let pair = _mm_hadd_ps(pair, pair);
    let mut sum = _mm_cvtss_f32(pair);
    while i < dim {
        if (packed[i / 8] >> (i % 8)) & 1 == 1 {
            sum += query[i];
        }
        i += 1;
    }
    sum
}

/// 4-bit codes: two codes per byte, decoded to 16 floats per iteration.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx2,fma")]
unsafe fn ip_ex4_avx512(query: &[f32], packed: &[u8], dim: usize) -> f32 {
    use std::arch::x86_64::{
        __m128i, _mm_and_si128, _mm_loadl_epi64, _mm_set1_epi8, _mm_srli_epi16,
        _mm_unpacklo_epi8, _mm512_cvtepi32_ps, _mm512_cvtepu8_epi32, _mm512_fmadd_ps,
        _mm512_loadu_ps, _mm512_reduce_add_ps, _mm512_setzero_ps,
    };

    let mut acc = _mm512_setzero_ps();
    let mut i = 0usize;
    while i + 16 <= dim {
        let raw = _mm_loadl_epi64(packed.as_ptr().add(i / 2) as *const __m128i);
        let low = _mm_and_si128(raw, _mm_set1_epi8(0x0F));
        let high = _mm_and_si128(_mm_srli_epi16(raw, 4), _mm_set1_epi8(0x0F));
        let codes = _mm_unpacklo_epi8(low, high);
        let floats = _mm512_cvtepi32_ps(_mm512_cvtepu8_epi32(codes));
        let query_vec = _mm512_loadu_ps(query.as_ptr().add(i));
        acc = _mm512_fmadd_ps(floats, query_vec, acc);
        i += 16;
    }
    let mut sum = _mm512_reduce_add_ps(acc);
    while i < dim {
        let byte = packed[i / 2];
        let code = if i % 2 == 0 { byte & 0x0F } else { byte >> 4 };
        sum += query[i] * code as f32;
        i += 1;
    }
    sum
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn ip_ex4_avx2(query: &[f32], packed: &[u8], dim: usize) -> f32 {
    use std::arch::x86_64::{
        _mm_add_ps, _mm_and_si128, _mm_cvtsi32_si128, _mm_cvtss_f32, _mm_hadd_ps,
        _mm_set1_epi8, _mm_srli_epi16, _mm_unpacklo_epi8, _mm256_castps256_ps128,
        _mm256_cvtepi32_ps, _mm256_cvtepu8_epi32, _mm256_extractf128_ps, _mm256_fmadd_ps,
        _mm256_loadu_ps, _mm256_setzero_ps,
    };

    let mut acc = _mm256_setzero_ps();
    let mut i = 0usize;
    while i + 8 <= dim {
        let byte = i / 2;
        let raw32 = u32::from_le_bytes([
            packed[byte],
            packed[byte + 1],
            packed[byte + 2],
            packed[byte + 3],
        ]);
        let raw = _mm_cvtsi32_si128(raw32 as i32);
        let low = _mm_and_si128(raw, _mm_set1_epi8(0x0F));
        let high = _mm_and_si128(_mm_srli_epi16(raw, 4), _mm_set1_epi8(0x0F));
        let codes = _mm_unpacklo_epi8(low, high);
        let floats = _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(codes));
        let query_vec = _mm256_loadu_ps(query.as_ptr().add(i));
        acc = _mm256_fmadd_ps(floats, query_vec, acc);
        i += 8;
    }
    let pair = _mm_add_ps(_mm256_castps256_ps128(acc), _mm256_extractf128_ps(acc, 1));
    let pair = _mm_hadd_ps(pair, pair);
    let pair = _mm_hadd_ps(pair, pair);
    let mut sum = _mm_cvtss_f32(pair);
    while i < dim {
        let byte = packed[i / 2];
        let code = if i % 2 == 0 { byte & 0x0F } else { byte >> 4 };
        sum += query[i] * code as f32;
        i += 1;
    }
    sum
}

/// AVX-512 kernel for 8-bit codes (one byte per dimension, 64 dims/iter).
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx2,fma")]
unsafe fn ip_generic_u8_avx512(query: &[f32], packed: &[u8], dim: usize) -> f32 {
    use std::arch::x86_64::{
        __m128i, _mm_loadu_si128, _mm512_cvtepi32_ps, _mm512_cvtepu8_epi32,
        _mm512_fmadd_ps, _mm512_loadu_ps, _mm512_reduce_add_ps, _mm512_setzero_ps,
    };

    let mut acc = _mm512_setzero_ps();
    let mut i = 0usize;
    while i + 64 <= dim {
        for chunk in 0..4 {
            let bytes =
                _mm_loadu_si128(packed.as_ptr().add(i + chunk * 16) as *const __m128i);
            let ints = _mm512_cvtepu8_epi32(bytes);
            let floats = _mm512_cvtepi32_ps(ints);
            let query_vec = _mm512_loadu_ps(query.as_ptr().add(i + chunk * 16));
            acc = _mm512_fmadd_ps(floats, query_vec, acc);
        }
        i += 64;
    }
    let mut sum = _mm512_reduce_add_ps(acc);
    while i < dim {
        sum += query[i] * packed[i] as f32;
        i += 1;
    }
    sum
}

/// AVX2 kernel for 8-bit codes (32 dims/iter).
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn ip_generic_u8_avx2(query: &[f32], packed: &[u8], dim: usize) -> f32 {
    use std::arch::x86_64::{
        __m128i, _mm_add_ps, _mm_cvtss_f32, _mm_hadd_ps, _mm_loadl_epi64,
        _mm256_castps256_ps128, _mm256_cvtepi32_ps, _mm256_cvtepu8_epi32,
        _mm256_extractf128_ps, _mm256_fmadd_ps, _mm256_loadu_ps, _mm256_setzero_ps,
    };

    let mut acc = _mm256_setzero_ps();
    let mut i = 0usize;
    while i + 32 <= dim {
        for chunk in 0..4 {
            let bytes =
                _mm_loadl_epi64(packed.as_ptr().add(i + chunk * 8) as *const __m128i);
            let floats = _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(bytes));
            let query_vec = _mm256_loadu_ps(query.as_ptr().add(i + chunk * 8));
            acc = _mm256_fmadd_ps(floats, query_vec, acc);
        }
        i += 32;
    }
    let low = _mm256_castps256_ps128(acc);
    let high = _mm256_extractf128_ps(acc, 1);
    let pair = _mm_add_ps(low, high);
    let pair = _mm_hadd_ps(pair, pair);
    let pair = _mm_hadd_ps(pair, pair);
    let mut sum = _mm_cvtss_f32(pair);
    while i < dim {
        sum += query[i] * packed[i] as f32;
        i += 1;
    }
    sum
}

/// AVX2 fallback: eight codes per iteration (8 * ex_bits bits fit in a u64)./// AVX2 fallback: eight codes per iteration (8 * ex_bits bits fit in a u64).
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn ip_generic_avx2(
    query: &[f32],
    packed: &[u8],
    padded_dim: usize,
    ex_bits: usize,
) -> f32 {
    use std::arch::x86_64::{
        _mm_add_ps, _mm_cvtss_f32, _mm_hadd_ps, _mm256_castps256_ps128,
        _mm256_extractf128_ps, _mm256_fmadd_ps, _mm256_loadu_ps, _mm256_setzero_ps,
    };

    let mask = (1u64 << ex_bits) - 1;
    let mut acc = _mm256_setzero_ps();
    let mut dim = 0usize;
    let mut byte = 0usize;
    let mut codes = [0f32; 8];
    while dim + 8 <= padded_dim {
        let window = read_u64_window(packed, byte);
        for (lane, code) in codes.iter_mut().enumerate() {
            *code = ((window >> (lane * ex_bits)) & mask) as f32;
        }
        let values = _mm256_loadu_ps(codes.as_ptr());
        let query_vec = _mm256_loadu_ps(query.as_ptr().add(dim));
        acc = _mm256_fmadd_ps(values, query_vec, acc);
        dim += 8;
        byte += ex_bits;
    }

    let low = _mm256_castps256_ps128(acc);
    let high = _mm256_extractf128_ps(acc, 1);
    let pair = _mm_add_ps(low, high);
    let pair = _mm_hadd_ps(pair, pair);
    let pair = _mm_hadd_ps(pair, pair);
    let mut sum = _mm_cvtss_f32(pair);
    while dim < padded_dim {
        sum += query[dim] * read_bits_lsb(packed, dim * ex_bits, ex_bits) as f32;
        dim += 1;
    }
    sum
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx2,fma")]
unsafe fn ip_generic_avx512(
    query: &[f32],
    packed: &[u8],
    padded_dim: usize,
    ex_bits: usize,
) -> f32 {
    use std::arch::x86_64::{
        __m256i, _mm256_loadu_si256, _mm512_cvtepi32_ps, _mm512_cvtepu16_epi32,
        _mm512_fmadd_ps, _mm512_loadu_ps, _mm512_reduce_add_ps, _mm512_setzero_ps,
    };

    let mut acc = _mm512_setzero_ps();
    let mut codes = [0u16; 16];
    let mut dim = 0usize;
    let mut bit = 0usize;

    // 16 codes always occupy a whole number of bytes (6/8/10 for 3/4/5 bits),
    // so aligned chunks never straddle a byte offset.
    while dim + 16 <= padded_dim {
        let byte = bit / 8;
        match ex_bits {
            4 => unsafe {
                use std::arch::x86_64::{
                    __m128i, _mm_and_si128, _mm_loadl_epi64, _mm_set1_epi8,
                    _mm_srli_epi16, _mm_unpacklo_epi8, _mm256_cvtepu8_epi16,
                };
                let raw = _mm_loadl_epi64(packed.as_ptr().add(byte) as *const __m128i);
                let lo = _mm_and_si128(raw, _mm_set1_epi8(0x0F));
                let hi = _mm_and_si128(_mm_srli_epi16(raw, 4), _mm_set1_epi8(0x0F));
                let interleaved = _mm_unpacklo_epi8(lo, hi);
                let packed_codes = _mm256_cvtepu8_epi16(interleaved);
                // SAFETY: `packed_codes` holds 16 lanes.
                let _ = packed_codes;
                std::arch::x86_64::_mm256_storeu_si256(
                    codes.as_mut_ptr() as *mut __m256i,
                    packed_codes,
                );
            },
            3 | 5 => {
                let window = read_u64_window(packed, byte);
                let second = if ex_bits == 5 {
                    read_u64_window(packed, byte + 8)
                } else {
                    0
                };
                let mask = (1u64 << ex_bits) - 1;
                for (lane, code) in codes.iter_mut().enumerate() {
                    let shift = lane * ex_bits;
                    let raw = if shift >= 64 {
                        second >> (shift - 64)
                    } else if shift + ex_bits > 64 {
                        (window >> shift) | (second << (64 - shift))
                    } else {
                        window >> shift
                    };
                    *code = (raw & mask) as u16;
                }
            }
            _ => {
                let code_mask: u128 = (1u128 << ex_bits) - 1;
                let offset = bit % 8;
                let window = packed_window(packed, byte);
                for (lane, code) in codes.iter_mut().enumerate() {
                    *code = ((window >> (offset + lane * ex_bits)) & code_mask) as u16;
                }
            }
        }
        let raw = _mm256_loadu_si256(codes.as_ptr() as *const __m256i);
        let floats = _mm512_cvtepi32_ps(_mm512_cvtepu16_epi32(raw));
        let query_vec = _mm512_loadu_ps(query.as_ptr().add(dim));
        acc = _mm512_fmadd_ps(floats, query_vec, acc);
        dim += 16;
        bit += 16 * ex_bits;
    }

    let mut sum = _mm512_reduce_add_ps(acc);
    while dim < padded_dim {
        sum += query[dim] * read_bits_lsb(packed, bit, ex_bits) as f32;
        dim += 1;
        bit += ex_bits;
    }
    sum
}

#[inline]
fn ex0_any(_query: &[f32], _packed: &[u8], _dim: usize, _ex_bits: usize) -> f32 {
    0.0
}

#[inline]
fn ex2_any(query: &[f32], packed: &[u8], dim: usize, _ex_bits: usize) -> f32 {
    ip_packed_ex2_f32(query, packed, dim)
}

#[inline]
fn ex6_any(query: &[f32], packed: &[u8], dim: usize, _ex_bits: usize) -> f32 {
    ip_packed_ex6_f32(query, packed, dim)
}

#[inline]
fn generic_any(query: &[f32], packed: &[u8], dim: usize, ex_bits: usize) -> f32 {
    ip_packed_ex_generic_f32(query, packed, dim, ex_bits)
}

pub fn select_excode_ipfunc(ex_bits: usize) -> ExIpFunc {
    match ex_bits {
        0 => ex0_any,                     // 1-bit total (binary only)
        2 => ex2_any,                     // 3-bit total (C++ layout)
        6 => ex6_any,                     // 7-bit total (C++ layout)
        1 | 3 | 4 | 5 | 7 => generic_any, // 2/4/5/6/8-bit total
        8 => generic_any, // 9-bit total falls back to the scalar generic path
        _ => panic!(
            "Unsupported ex_bits: {}. Supported total_bits are 1..=9.",
            ex_bits
        ),
    }
}

#[cfg(test)]
mod dispatch_tests {
    use super::*;

    #[test]
    fn lower_bound_mask_matches_scalar() {
        for step in 0..64usize {
            let mut bounds = [0.0f32; FASTSCAN_BATCH_SIZE];
            for (i, bound) in bounds.iter_mut().enumerate() {
                *bound = match (i + step) % 7 {
                    0 => -1.0,
                    1 => 0.0,
                    2 => 5.5,
                    3 => 100.0,
                    4 => f32::INFINITY,
                    5 => f32::NEG_INFINITY,
                    _ => f32::NAN,
                };
            }
            let distk = ((step % 5) as f32) * 25.0;
            assert_eq!(
                lower_bound_mask(&bounds, distk),
                lower_bound_mask_scalar(&bounds, distk),
                "step {step} distk {distk}"
            );
        }
    }

    #[test]
    fn test_select_excode_ipfunc_ex0() {
        let ip_func = select_excode_ipfunc(0);
        let query = vec![1.0f32; 960];
        let packed = vec![0u8; 960 / 16 * 2];
        let result = ip_func(&query, &packed, 960, 0);
        assert_eq!(result, 0.0, "ex_bits=0 should always return 0.0");
    }

    #[test]
    fn test_select_excode_ipfunc_ex2() {
        let ip_func = select_excode_ipfunc(2);
        let query = vec![1.0f32; 960];
        let ex_code = vec![2u16; 960];
        let mut packed = vec![0u8; 960 / 16 * 4];
        pack_ex_code_2bit_cpp_compat(&ex_code, &mut packed, 960);

        let result = ip_func(&query, &packed, 960, 2);
        assert!((result - 1920.0).abs() < 1e-3, "ex_bits=2: 960 * 2 = 1920");
    }

    #[test]
    fn test_select_excode_ipfunc_ex6() {
        let ip_func = select_excode_ipfunc(6);
        let query = vec![1.0f32; 960];
        let ex_code = vec![10u16; 960];
        let mut packed = vec![0u8; 960 / 16 * 12];
        pack_ex_code_6bit_cpp_compat(&ex_code, &mut packed, 960);

        let result = ip_func(&query, &packed, 960, 6);
        assert!((result - 9600.0).abs() < 1e-3, "ex_bits=6: 960 * 10 = 9600");
    }

    #[test]
    #[should_panic(expected = "Unsupported ex_bits: 9")]
    fn test_select_excode_ipfunc_unsupported() {
        select_excode_ipfunc(9); // Should panic
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn generic_avx2_matches_unpacked_dot() {
        if !is_x86_feature_detected!("avx2") || !is_x86_feature_detected!("fma") {
            return;
        }
        for ex_bits in [1usize, 3, 4, 5, 7, 8] {
            for dim in [16usize, 200, 960] {
                let (query, packed, want) = generic_fixture(dim, ex_bits);
                let got = unsafe { ip_generic_avx2(&query, &packed, dim, ex_bits) };
                assert!(
                    (got - want).abs() <= 1e-2 * want.abs().max(1.0),
                    "avx2 ex_bits={ex_bits} dim={dim}: got {got} want {want}"
                );
                let dedicated = match ex_bits {
                    1 => Some(unsafe { ip_ex1_avx2(&query, &packed, dim) }),
                    4 => Some(unsafe { ip_ex4_avx2(&query, &packed, dim) }),
                    _ => None,
                };
                if let Some(got) = dedicated {
                    assert!(
                        (got - want).abs() <= 1e-2 * want.abs().max(1.0),
                        "dedicated avx2 ex_bits={ex_bits} dim={dim}: got {got} want {want}"
                    );
                }
            }
        }
    }

    #[test]
    fn generic_scalar_matches_unpacked_dot() {
        for ex_bits in [1usize, 3, 4, 5, 7, 8] {
            for dim in [16usize, 200, 960] {
                let (query, packed, want) = generic_fixture(dim, ex_bits);
                let got = ip_generic_scalar(&query, &packed, dim, ex_bits);
                assert!(
                    (got - want).abs() <= 1e-2 * want.abs().max(1.0),
                    "scalar ex_bits={ex_bits} dim={dim}: got {got} want {want}"
                );
            }
        }
    }

    fn generic_fixture(dim: usize, ex_bits: usize) -> (Vec<f32>, Vec<u8>, f32) {
        let query: Vec<f32> = (0..dim).map(|i| (i as f32 * 0.013).sin()).collect();
        let mask = (1u16 << ex_bits) - 1;
        let ex_code: Vec<u16> = (0..dim)
            .map(|i| ((i as u16).wrapping_mul(7).wrapping_add(ex_bits as u16)) & mask)
            .collect();
        let mut packed = vec![0u8; (dim * ex_bits).div_ceil(8)];
        pack_ex_code(&ex_code, &mut packed, dim, ex_bits as u8);
        let mut unpacked = vec![0u16; dim];
        unpack_ex_code(&packed, &mut unpacked, dim, ex_bits as u8);
        let want: f32 = query
            .iter()
            .zip(&unpacked)
            .map(|(q, c)| q * (*c as f32))
            .sum();
        (query, packed, want)
    }

    #[test]
    fn generic_estimator_matches_unpacked_dot() {
        for ex_bits in [1usize, 3, 4, 5, 7, 8] {
            for dim in [16usize, 32, 200, 960] {
                let query: Vec<f32> =
                    (0..dim).map(|i| (i as f32 * 0.013).sin()).collect();
                let mask = (1u16 << ex_bits) - 1;
                let ex_code: Vec<u16> = (0..dim)
                    .map(|i| {
                        ((i as u16).wrapping_mul(7).wrapping_add(ex_bits as u16)) & mask
                    })
                    .collect();
                let mut packed = vec![0u8; (dim * ex_bits).div_ceil(8)];
                pack_ex_code(&ex_code, &mut packed, dim, ex_bits as u8);
                let mut unpacked = vec![0u16; dim];
                unpack_ex_code(&packed, &mut unpacked, dim, ex_bits as u8);
                let want: f32 = query
                    .iter()
                    .zip(&unpacked)
                    .map(|(q, c)| q * (*c as f32))
                    .sum();
                let got = ip_packed_ex_generic_f32(&query, &packed, dim, ex_bits);
                assert!(
                    (got - want).abs() <= 1e-2 * want.abs().max(1.0),
                    "ex_bits={ex_bits} dim={dim}: got {got} want {want}"
                );
            }
        }
    }

    #[test]
    fn test_pack_unpack_binary_roundtrip() {
        use rand::Rng;
        let dim: usize = 32;
        let mut rng = rand::thread_rng();
        let binary_code: Vec<u8> = (0..dim).map(|_| rng.gen_range(0..2)).collect();
        let mut packed = vec![0u8; dim.div_ceil(8)];
        let mut unpacked = vec![0u8; dim];

        pack_binary_code(&binary_code, &mut packed, dim);
        unpack_binary_code(&packed, &mut unpacked, dim);

        assert_eq!(binary_code, unpacked, "Binary code roundtrip failed");
    }

    #[test]
    fn test_pack_unpack_6bit_roundtrip() {
        use rand::Rng;
        let dim = 32;
        let mut rng = rand::thread_rng();
        let ex_code: Vec<u16> = (0..dim).map(|_| rng.gen_range(0..64)).collect();
        let mut packed = vec![0u8; dim / 16 * 12];
        let mut unpacked = vec![0u16; dim];

        pack_ex_code_6bit_cpp_compat(&ex_code, &mut packed, dim);
        unpack_ex_code_6bit_cpp_compat(&packed, &mut unpacked, dim);

        assert_eq!(ex_code, unpacked, "6-bit roundtrip failed");
    }
    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_avx2_binary_pack_unpack_matches_scalar() {
        if !std::arch::is_x86_feature_detected!("avx2") {
            return;
        }
        for dim in [
            0usize, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 127, 128, 960,
        ] {
            let binary: Vec<u8> = (0..dim)
                .map(|index| ((index * 37 + 11) % 2) as u8)
                .collect();
            let mut scalar = vec![0u8; dim.div_ceil(8)];
            let mut avx2 = vec![0u8; dim.div_ceil(8)];
            pack_binary_code_scalar(&binary, &mut scalar, dim);
            unsafe {
                pack_binary_code_avx2(&binary, &mut avx2, dim);
            }
            assert_eq!(scalar, avx2, "pack mismatch at dim {dim}");

            let mut unpacked = vec![0u8; dim];
            unsafe {
                unpack_binary_code_avx2(&avx2, &mut unpacked, dim);
            }
            assert_eq!(binary, unpacked, "unpack mismatch at dim {dim}");
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_avx2_fastscan_accumulate_matches_scalar() {
        if !std::arch::is_x86_feature_detected!("avx2") {
            return;
        }
        for dim in [16usize, 32, 64, 128] {
            let packed_len = 32 * (dim / 8);
            let lut_len = (dim / 4) * 16;
            let packed_codes: Vec<u8> = (0..packed_len)
                .map(|index| ((index * 73 + 19) & 0xff) as u8)
                .collect();
            let lut: Vec<i8> = (0..lut_len)
                .map(|index| ((index * 29 + 7) % 61) as i8 - 30)
                .collect();
            let mut scalar = [0u16; FASTSCAN_BATCH_SIZE];
            let mut avx2 = [0u16; FASTSCAN_BATCH_SIZE];
            accumulate_batch_scalar(&packed_codes, &lut, dim, &mut scalar);
            unsafe {
                accumulate_batch_avx2_impl(&packed_codes, &lut, dim, &mut avx2);
            }
            assert_eq!(scalar, avx2, "FastScan mismatch at dim {dim}");
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_sse2_binary_pack_unpack_matches_scalar() {
        assert!(std::arch::is_x86_feature_detected!("sse2"));
        for dim in [
            0usize, 1, 7, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 960,
        ] {
            let binary: Vec<u8> = (0..dim)
                .map(|index| ((index * 41 + 13) % 2) as u8)
                .collect();
            let mut scalar = vec![0u8; dim.div_ceil(8)];
            let mut sse2 = vec![0u8; dim.div_ceil(8)];
            pack_binary_code_scalar(&binary, &mut scalar, dim);
            unsafe {
                pack_binary_code_sse2(&binary, &mut sse2, dim);
            }
            assert_eq!(scalar, sse2, "SSE2 pack mismatch at dim {dim}");

            let mut unpacked = vec![0u8; dim];
            unsafe {
                unpack_binary_code_sse2(&sse2, &mut unpacked, dim);
            }
            assert_eq!(binary, unpacked, "SSE2 unpack mismatch at dim {dim}");
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    #[ignore = "performance smoke; run with --ignored --nocapture"]
    fn simd_performance_smoke() {
        use std::hint::black_box;
        use std::time::Instant;

        fn time_ns<F: FnMut()>(mut work: F, iterations: usize) -> f64 {
            for _ in 0..(iterations / 10 + 1) {
                work();
            }
            let start = Instant::now();
            for _ in 0..iterations {
                work();
            }
            start.elapsed().as_nanos() as f64 / iterations as f64
        }

        let dim = 960usize;
        let binary: Vec<u8> = (0..dim).map(|i| ((i * 37 + 11) % 2) as u8).collect();
        let packed_len = dim.div_ceil(8);
        let mut packed = vec![0u8; packed_len];
        let mut unpacked = vec![0u8; dim];

        let iterations = 20_000;
        let mut scalar_pack = time_ns(
            || {
                pack_binary_code_scalar(&binary, &mut packed, dim);
                black_box(&packed);
            },
            iterations,
        );
        let mut avx2_pack = f64::NAN;
        let mut avx512_pack = f64::NAN;
        let mut sse2_pack = f64::NAN;
        unsafe {
            if std::arch::is_x86_feature_detected!("sse2") {
                sse2_pack = time_ns(
                    || {
                        pack_binary_code_sse2(&binary, &mut packed, dim);
                        black_box(&packed);
                    },
                    iterations,
                );
            }
            if std::arch::is_x86_feature_detected!("avx2") {
                avx2_pack = time_ns(
                    || {
                        pack_binary_code_avx2(&binary, &mut packed, dim);
                        black_box(&packed);
                    },
                    iterations,
                );
            }
            if std::arch::is_x86_feature_detected!("avx512f")
                && std::arch::is_x86_feature_detected!("avx512bw")
            {
                avx512_pack = time_ns(
                    || {
                        pack_binary_code_avx512(&binary, &mut packed, dim);
                        black_box(&packed);
                    },
                    iterations,
                );
            }
        }

        let mut scalar_unpack = time_ns(
            || {
                unpack_binary_code_scalar(&packed, &mut unpacked, dim);
                black_box(&unpacked);
            },
            iterations,
        );
        let mut sse2_unpack = f64::NAN;
        let mut avx2_unpack = f64::NAN;
        let mut avx512_unpack = f64::NAN;
        unsafe {
            if std::arch::is_x86_feature_detected!("sse2") {
                sse2_unpack = time_ns(
                    || {
                        unpack_binary_code_sse2(&packed, &mut unpacked, dim);
                        black_box(&unpacked);
                    },
                    iterations,
                );
            }
            if std::arch::is_x86_feature_detected!("avx2") {
                avx2_unpack = time_ns(
                    || {
                        unpack_binary_code_avx2(&packed, &mut unpacked, dim);
                        black_box(&unpacked);
                    },
                    iterations,
                );
            }
            if std::arch::is_x86_feature_detected!("avx512f")
                && std::arch::is_x86_feature_detected!("avx512bw")
            {
                avx512_unpack = time_ns(
                    || {
                        unpack_binary_code_avx512(&packed, &mut unpacked, dim);
                        black_box(&unpacked);
                    },
                    iterations,
                );
            }
        }

        let packed_len = 32 * (dim / 8);
        let lut_len = (dim / 4) * 16;
        let packed_codes: Vec<u8> = (0..packed_len)
            .map(|index| ((index * 73 + 19) & 0xff) as u8)
            .collect();
        let lut: Vec<i8> = (0..lut_len)
            .map(|index| ((index * 29 + 7) % 61) as i8 - 30)
            .collect();
        let mut results = [0u16; FASTSCAN_BATCH_SIZE];
        let fastscan_iterations = 20_000;
        let scalar_fastscan = time_ns(
            || {
                accumulate_batch_scalar(&packed_codes, &lut, dim, &mut results);
                black_box(&results);
            },
            fastscan_iterations,
        );
        let mut avx2_fastscan = f64::NAN;
        let mut avx512_fastscan = f64::NAN;
        unsafe {
            if std::arch::is_x86_feature_detected!("avx2") {
                avx2_fastscan = time_ns(
                    || {
                        accumulate_batch_avx2_impl(
                            &packed_codes,
                            &lut,
                            dim,
                            &mut results,
                        );
                        black_box(&results);
                    },
                    fastscan_iterations,
                );
            }
            if std::arch::is_x86_feature_detected!("avx512f")
                && std::arch::is_x86_feature_detected!("avx512bw")
            {
                avx512_fastscan = time_ns(
                    || {
                        accumulate_batch_avx512_impl(
                            &packed_codes,
                            &lut,
                            dim,
                            &mut results,
                        );
                        black_box(&results);
                    },
                    fastscan_iterations,
                );
            }
        }

        eprintln!("SIMD performance (ns/op, dim={dim})");
        eprintln!(
            "pack  scalar={scalar_pack:.1} sse2={sse2_pack:.1} avx2={avx2_pack:.1} avx512={avx512_pack:.1}"
        );
        eprintln!(
            "unpack scalar={scalar_unpack:.1} sse2={sse2_unpack:.1} avx2={avx2_unpack:.1} avx512={avx512_unpack:.1}"
        );
        eprintln!(
            "fastscan scalar={scalar_fastscan:.1} avx2={avx2_fastscan:.1} avx512={avx512_fastscan:.1}"
        );
        scalar_pack = black_box(scalar_pack);
        scalar_unpack = black_box(scalar_unpack);
        let _ = (scalar_pack, scalar_unpack);
    }
}
