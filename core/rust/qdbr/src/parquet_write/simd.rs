//! SIMD-optimized encoding for Parquet definition levels and nullable PLAIN compaction.
//!
//! This module dispatches through [`crate::kernel::simd`] so definition-level RLE probing,
//! bitpacking, min/max statistics, and nullable PLAIN value compaction execute with full-width
//! NEON, AVX2, and AVX-512 instructions instead of falling back to baseline SSE2 on x86-64.

use std::io::Write;
use std::ptr;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Select, Simd};

use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};
use parquet2::bloom_filter::{hash_native, BloomFilterBuilder};

/// Result of SIMD definition level encoding, containing both the encoded
/// buffer and statistics computed during the encoding pass.
pub struct DefLevelResult<T> {
    pub null_count: usize,
    pub max: Option<T>,
    pub min: Option<T>,
}

// Probe sizes for early exit optimization
// 128 elements for 64-bit types (16 SIMD chunks of 8)
// 256 elements for 32-bit types (16 SIMD chunks of 16)
const PROBE_SIZE_64: usize = 128;
const PROBE_SIZE_32: usize = 256;

/// Output byte buffer size per bitpack dispatch (4 KiB = 32,768 values, stays L1-resident).
const BITPACK_OUT_BYTES: usize = 4_096;
/// Number of 8-value chunks per 64-bit bitpack dispatch (`4096 * 8 = 32,768` values).
const BITPACK_CHUNKS_64: usize = BITPACK_OUT_BYTES;
/// Number of 16-value chunks per 32-bit bitpack dispatch (`2048 * 16 = 32,768` values = 4096 bytes).
const BITPACK_CHUNKS_32: usize = BITPACK_OUT_BYTES / 2;

// IEEE-754 floating point NaN detection constants.
//
// A value is NaN if: (bits & SIGN_MASK) > INFINITY_BITS.

/// Mask to clear the sign bit from f64, leaving exponent and mantissa.
const F64_SIGN_MASK: i64 = 0x7FFF_FFFF_FFFF_FFFF_u64 as i64;
/// Bit pattern for positive infinity in f64 (exponent all 1s, mantissa all 0s).
const F64_INFINITY_BITS: i64 = 0x7FF0_0000_0000_0000_u64 as i64;

/// Mask to clear the sign bit from f32, leaving exponent and mantissa.
const F32_SIGN_MASK: i32 = 0x7FFF_FFFF_u32 as i32;
/// Bit pattern for positive infinity in f32 (exponent all 1s, mantissa all 0s).
const F32_INFINITY_BITS: i32 = 0x7F80_0000_u32 as i32;

/// Outcome of the SIMD RLE uniform-pattern scan.
#[derive(Copy, Clone, PartialEq, Eq)]
enum RleKind {
    AllPresent,
    AllNull,
    Mixed,
}

struct RleScan<T> {
    kind: RleKind,
    min: Option<T>,
    max: Option<T>,
}

/// Lane-wise min and max for the float statistics loops.
///
/// The statistics only see values that are not null, and a null float is NaN, so no operand
/// here is NaN. On aarch64 a single NEON `fminnm` or `fmaxnm` is exact; other targets compare
/// and select, which x86-64 compiles to `vminpd`/`vmaxpd`/`vminps`/`vmaxps`.
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod lanes {
    use std::arch::aarch64::{
        float32x4_t, float64x2_t, vmaxnmq_f32, vmaxnmq_f64, vminnmq_f32, vminnmq_f64,
    };
    use std::simd::Simd;

    /// Applies a NEON operation to each of the four 128-bit registers of a 512-bit vector.
    macro_rules! per_register {
        ($op:ident, $register:ty, $a:expr, $b:expr) => {{
            // SAFETY: a 512-bit vector holds the same lanes, in the same order, as four 128-bit
            // registers, and NEON is enabled at compile time.
            unsafe {
                let a: [$register; 4] = std::mem::transmute($a);
                let b: [$register; 4] = std::mem::transmute($b);
                std::mem::transmute([
                    $op(a[0], b[0]),
                    $op(a[1], b[1]),
                    $op(a[2], b[2]),
                    $op(a[3], b[3]),
                ])
            }
        }};
    }

    #[inline(always)]
    pub(super) fn min_f64x8(a: Simd<f64, 8>, b: Simd<f64, 8>) -> Simd<f64, 8> {
        per_register!(vminnmq_f64, float64x2_t, a, b)
    }

    #[inline(always)]
    pub(super) fn max_f64x8(a: Simd<f64, 8>, b: Simd<f64, 8>) -> Simd<f64, 8> {
        per_register!(vmaxnmq_f64, float64x2_t, a, b)
    }

    #[inline(always)]
    pub(super) fn min_f32x16(a: Simd<f32, 16>, b: Simd<f32, 16>) -> Simd<f32, 16> {
        per_register!(vminnmq_f32, float32x4_t, a, b)
    }

    #[inline(always)]
    pub(super) fn max_f32x16(a: Simd<f32, 16>, b: Simd<f32, 16>) -> Simd<f32, 16> {
        per_register!(vmaxnmq_f32, float32x4_t, a, b)
    }
}

#[cfg(not(all(target_arch = "aarch64", target_feature = "neon")))]
mod lanes {
    use std::simd::cmp::SimdPartialOrd;
    use std::simd::{Select, Simd};

    #[inline(always)]
    pub(super) fn min_f64x8(a: Simd<f64, 8>, b: Simd<f64, 8>) -> Simd<f64, 8> {
        b.simd_lt(a).select(b, a)
    }

    #[inline(always)]
    pub(super) fn max_f64x8(a: Simd<f64, 8>, b: Simd<f64, 8>) -> Simd<f64, 8> {
        b.simd_gt(a).select(b, a)
    }

    #[inline(always)]
    pub(super) fn min_f32x16(a: Simd<f32, 16>, b: Simd<f32, 16>) -> Simd<f32, 16> {
        b.simd_lt(a).select(b, a)
    }

    #[inline(always)]
    pub(super) fn max_f32x16(a: Simd<f32, 16>, b: Simd<f32, 16>) -> Simd<f32, 16> {
        b.simd_gt(a).select(b, a)
    }
}

use lanes::{max_f32x16, max_f64x8, min_f32x16, min_f64x8};

/// Helper for writing bitpacked definition levels with partial byte handling.
/// Tracks accumulated bits when data is not byte-aligned (e.g., due to `column_top`).
struct BitWriter<'a, W: Write> {
    writer: &'a mut W,
    partial_byte: u8,
    partial_bits: usize,
}

impl<'a, W: Write> BitWriter<'a, W> {
    #[inline(always)]
    fn new(writer: &'a mut W, initial_partial_bits: usize) -> Self {
        Self {
            writer,
            partial_byte: 0,
            partial_bits: initial_partial_bits,
        }
    }

    /// Writes a batch of whole bytes, merging with any partial bits from `column_top`.
    #[inline]
    fn write_bytes(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        if self.partial_bits == 0 {
            return self.writer.write_all(bytes);
        }
        let shift = self.partial_bits;
        let inv = 8 - shift;
        let mut prev = self.partial_byte;
        let mut shifted = [0u8; BITPACK_OUT_BYTES];
        for chunk in bytes.chunks(BITPACK_OUT_BYTES) {
            for (dst, &b) in shifted.iter_mut().zip(chunk) {
                *dst = prev | (b << shift);
                prev = b >> inv;
            }
            self.writer.write_all(&shifted[..chunk.len()])?;
        }
        self.partial_byte = prev;
        Ok(())
    }

    /// Writes a variable number of bits (1..=8), merging with any partial bits.
    #[inline(always)]
    fn write_bits(&mut self, bits: u8, num_bits: usize) -> std::io::Result<()> {
        if self.partial_bits == 0 {
            if num_bits == 8 {
                self.writer.write_all(&[bits])?;
            } else {
                self.partial_byte = bits;
                self.partial_bits = num_bits;
            }
        } else {
            let combined = self.partial_byte | (bits << self.partial_bits);
            let total_bits = self.partial_bits + num_bits;
            if total_bits >= 8 {
                self.writer.write_all(&[combined])?;
                self.partial_byte = bits >> (8 - self.partial_bits);
                self.partial_bits = total_bits - 8;
            } else {
                self.partial_byte = combined;
                self.partial_bits = total_bits;
            }
        }
        Ok(())
    }

    /// Flushes any remaining partial byte.
    #[inline(always)]
    fn flush(&mut self) -> std::io::Result<()> {
        if self.partial_bits > 0 {
            self.writer.write_all(&[self.partial_byte])?;
            self.partial_bits = 0;
        }
        Ok(())
    }
}

/// Writes `count` zero bytes for the leading `column_top` nulls in bulk chunks.
fn write_zero_bytes<W: Write>(writer: &mut W, mut count: usize) -> std::io::Result<()> {
    const ZEROS: [u8; 256] = [0u8; 256];
    while count > 0 {
        let n = count.min(ZEROS.len());
        writer.write_all(&ZEROS[..n])?;
        count -= n;
    }
    Ok(())
}

#[inline(always)]
fn f64_is_nan(val: f64) -> bool {
    let bits = val.to_bits() as i64;
    (bits & F64_SIGN_MASK) > F64_INFINITY_BITS
}

#[inline(always)]
fn f32_is_nan(val: f32) -> bool {
    let bits = val.to_bits() as i32;
    (bits & F32_SIGN_MASK) > F32_INFINITY_BITS
}

/// Hashes `f64` for a bloom filter, canonicalizing `-0.0` to `+0.0`.
#[inline(always)]
fn hash_f64(val: f64) -> u64 {
    let normalized = if val == 0.0 { 0.0f64 } else { val };
    hash_native(normalized)
}

/// Hashes `f32` for a bloom filter, canonicalizing `-0.0` to `+0.0`.
#[inline(always)]
fn hash_f32(val: f32) -> u64 {
    let normalized = if val == 0.0 { 0.0f32 } else { val };
    hash_native(normalized)
}

// ============================================================================
// Definition levels + SIMD stats (`i64`, `i32`, `f64`, `f32`)
// ============================================================================

macro_rules! impl_def_levels_simd {
    (
        ty: $ty:ty,
        lanes: $lanes:literal,
        bytes_per_chunk: $bpc:literal,
        mask_ty: $mask_ty:ty,
        full_mask: $full_mask:literal,
        probe_size: $probe_size:ident,
        bitpack_chunks: $bitpack_chunks:ident,
        encode_fn: $encode_fn:ident,
        encode_tier_fn: $encode_tier_fn:ident,
        bitpack_fn: $bitpack_fn:ident,
        scan_task: $scan_task:ident,
        bitpack_task: $bitpack_task:ident,
        min_init: $min_init:expr,
        max_init: $max_init:expr,
        max_rle_init: $max_rle_init:expr,
        is_present_scalar: |$pv:ident| $is_present_scalar:expr,
        bloom_hash: $bloom_hash:ident,
        simd_min: |$min_a:ident, $min_b:ident| $simd_min:expr,
        simd_max: |$max_a:ident, $max_b:ident| $simd_max:expr,
        simd_not_null_setup: { $($setup:stmt;)* },
        simd_not_null: |$vals:ident| $not_null_expr:expr
    ) => {
        /// Encodes definition levels using tiered SIMD (`NEON`/`AVX2`/`AVX-512`).
        pub fn $encode_fn<W: Write>(
            writer: &mut W,
            slice: &[$ty],
            column_top: usize,
            compute_stats: bool,
            bloom_hashes: Option<&mut BloomFilterBuilder>,
        ) -> std::io::Result<DefLevelResult<$ty>> {
            $encode_tier_fn(
                Tier::detect(),
                writer,
                slice,
                column_top,
                compute_stats,
                bloom_hashes,
            )
        }

        pub(crate) fn $encode_tier_fn<W: Write>(
            tier: Tier,
            writer: &mut W,
            slice: &[$ty],
            column_top: usize,
            compute_stats: bool,
            mut bloom_hashes: Option<&mut BloomFilterBuilder>,
        ) -> std::io::Result<DefLevelResult<$ty>> {
            if column_top == 0 {
                if slice.is_empty() {
                    write_rle_all_ones(writer, 0)?;
                    return Ok(DefLevelResult { null_count: 0, max: None, min: None });
                }
                let scan = dispatch(tier, $scan_task { slice, compute_stats });
                match scan.kind {
                    RleKind::AllPresent => {
                        write_rle_all_ones(writer, slice.len())?;
                        if let Some(ref mut h) = bloom_hashes {
                            h.reserve(slice.len());
                            for &val in slice {
                                h.insert($bloom_hash(val));
                            }
                        }
                        return Ok(DefLevelResult { null_count: 0, max: scan.max, min: scan.min });
                    }
                    RleKind::AllNull => {
                        write_rle_all_zeros(writer, slice.len())?;
                        return Ok(DefLevelResult {
                            null_count: slice.len(),
                            max: None,
                            min: None,
                        });
                    }
                    RleKind::Mixed => {}
                }
            }

            $bitpack_fn(tier, writer, slice, column_top, compute_stats, bloom_hashes)
        }

        struct $scan_task<'a> {
            slice: &'a [$ty],
            compute_stats: bool,
        }

        impl SimdTask for $scan_task<'_> {
            type Output = RleScan<$ty>;

            #[inline(always)]
            fn run<S: Isa>(self, _simd: S) -> RleScan<$ty> {
                let Self { slice, compute_stats } = self;
                $($setup)*
                let probe_len = slice.len().min($probe_size);
                let (probe_chunks, probe_rem) = slice[..probe_len].as_chunks::<$lanes>();
                let mut all_not_null = true;
                let mut all_null = true;

                for chunk in probe_chunks {
                    let $vals = Simd::<$ty, $lanes>::from_array(*chunk);
                    let mask = ($not_null_expr).to_bitmask();
                    if mask != $full_mask {
                        all_not_null = false;
                    }
                    if mask != 0 {
                        all_null = false;
                    }
                    if !all_not_null && !all_null {
                        return RleScan { kind: RleKind::Mixed, min: None, max: None };
                    }
                }
                for &$pv in probe_rem {
                    if !($is_present_scalar) {
                        all_not_null = false;
                    } else {
                        all_null = false;
                    }
                    if !all_not_null && !all_null {
                        return RleScan { kind: RleKind::Mixed, min: None, max: None };
                    }
                }

                let (rest_chunks, rest_rem) = slice[probe_len..].as_chunks::<$lanes>();
                if all_not_null {
                    let mut min_vec = Simd::<$ty, $lanes>::splat($min_init);
                    let mut max_vec = Simd::<$ty, $lanes>::splat($max_rle_init);
                    let mut min_rem = $min_init;
                    let mut max_rem = $max_rle_init;
                    if compute_stats {
                        for chunk in probe_chunks {
                            let $vals = Simd::<$ty, $lanes>::from_array(*chunk);
                            let ($min_a, $min_b) = (min_vec, $vals);
                            min_vec = $simd_min;
                            let ($max_a, $max_b) = (max_vec, $vals);
                            max_vec = $simd_max;
                        }
                        for &val in probe_rem {
                            min_rem = min_rem.min(val);
                            max_rem = max_rem.max(val);
                        }
                        for chunk in rest_chunks {
                            let $vals = Simd::<$ty, $lanes>::from_array(*chunk);
                            if ($not_null_expr).to_bitmask() != $full_mask {
                                return RleScan { kind: RleKind::Mixed, min: None, max: None };
                            }
                            let ($min_a, $min_b) = (min_vec, $vals);
                            min_vec = $simd_min;
                            let ($max_a, $max_b) = (max_vec, $vals);
                            max_vec = $simd_max;
                        }
                        for &$pv in rest_rem {
                            if !($is_present_scalar) {
                                return RleScan { kind: RleKind::Mixed, min: None, max: None };
                            }
                            min_rem = min_rem.min($pv);
                            max_rem = max_rem.max($pv);
                        }
                        return RleScan {
                            kind: RleKind::AllPresent,
                            min: Some(min_vec.reduce_min().min(min_rem)),
                            max: Some(max_vec.reduce_max().max(max_rem)),
                        };
                    }
                    for chunk in rest_chunks {
                        let $vals = Simd::<$ty, $lanes>::from_array(*chunk);
                        if ($not_null_expr).to_bitmask() != $full_mask {
                            return RleScan { kind: RleKind::Mixed, min: None, max: None };
                        }
                    }
                    for &$pv in rest_rem {
                        if !($is_present_scalar) {
                            return RleScan { kind: RleKind::Mixed, min: None, max: None };
                        }
                    }
                    RleScan { kind: RleKind::AllPresent, min: None, max: None }
                } else {
                    for chunk in rest_chunks {
                        let $vals = Simd::<$ty, $lanes>::from_array(*chunk);
                        if ($not_null_expr).to_bitmask() != 0 {
                            return RleScan { kind: RleKind::Mixed, min: None, max: None };
                        }
                    }
                    for &$pv in rest_rem {
                        if $is_present_scalar {
                            return RleScan { kind: RleKind::Mixed, min: None, max: None };
                        }
                    }
                    RleScan { kind: RleKind::AllNull, min: None, max: None }
                }
            }
        }

        struct $bitpack_task<'a> {
            chunks: &'a [[$ty; $lanes]],
            out: &'a mut [[u8; $bpc]],
            compute_stats: bool,
        }

        impl SimdTask for $bitpack_task<'_> {
            type Output = (usize, $ty, $ty);

            #[inline(always)]
            fn run<S: Isa>(self, _simd: S) -> (usize, $ty, $ty) {
                let Self { chunks, out, compute_stats } = self;
                $($setup)*
                let min_sentinel = Simd::<$ty, $lanes>::splat($min_init);
                let max_sentinel = Simd::<$ty, $lanes>::splat($max_init);
                let mut min_vec = min_sentinel;
                let mut max_vec = max_sentinel;
                let mut null_count = 0usize;

                if compute_stats {
                    for (chunk, dst) in chunks.iter().zip(out.iter_mut()) {
                        let $vals = Simd::<$ty, $lanes>::from_array(*chunk);
                        let not_null = $not_null_expr;
                        let mask = not_null.to_bitmask() as $mask_ty;
                        *dst = mask.to_le_bytes();
                        null_count += $lanes - mask.count_ones() as usize;
                        let ($min_a, $min_b) = (min_vec, not_null.select($vals, min_sentinel));
                        min_vec = $simd_min;
                        let ($max_a, $max_b) = (max_vec, not_null.select($vals, max_sentinel));
                        max_vec = $simd_max;
                    }
                } else {
                    for (chunk, dst) in chunks.iter().zip(out.iter_mut()) {
                        let $vals = Simd::<$ty, $lanes>::from_array(*chunk);
                        let mask = ($not_null_expr).to_bitmask() as $mask_ty;
                        *dst = mask.to_le_bytes();
                        null_count += $lanes - mask.count_ones() as usize;
                    }
                }
                (null_count, min_vec.reduce_min(), max_vec.reduce_max())
            }
        }

        fn $bitpack_fn<W: Write>(
            tier: Tier,
            writer: &mut W,
            slice: &[$ty],
            column_top: usize,
            compute_stats: bool,
            mut bloom_hashes: Option<&mut BloomFilterBuilder>,
        ) -> std::io::Result<DefLevelResult<$ty>> {
            let mut data_null_count = 0usize;
            let mut min_val = $min_init;
            let mut max_val = $max_init;

            let num_rows = column_top + slice.len();
            write_bitpacked_header(writer, num_rows)?;
            write_zero_bytes(writer, column_top / 8)?;

            let mut bit_writer = BitWriter::new(writer, column_top % 8);
            let (chunks, remainder) = slice.as_chunks::<$lanes>();
            let mut out_buf = [[0u8; $bpc]; $bitpack_chunks];

            for block in chunks.chunks($bitpack_chunks) {
                let out_slice = &mut out_buf[..block.len()];
                let (block_nulls, bmin, bmax) = dispatch(
                    tier,
                    $bitpack_task { chunks: block, out: out_slice, compute_stats },
                );
                data_null_count += block_nulls;
                if compute_stats {
                    min_val = min_val.min(bmin);
                    max_val = max_val.max(bmax);
                }
                bit_writer.write_bytes(out_slice.as_flattened())?;
                if let Some(ref mut h) = bloom_hashes {
                    let block_present = block.len() * $lanes - block_nulls;
                    if block_present > 0 {
                        h.reserve(block_present);
                        for chunk in block {
                            for &$pv in chunk {
                                if $is_present_scalar {
                                    h.insert($bloom_hash($pv));
                                }
                            }
                        }
                    }
                }
            }

            if !remainder.is_empty() {
                for rem_chunk in remainder.chunks(8) {
                    let mut rem_byte: u8 = 0;
                    for (i, &$pv) in rem_chunk.iter().enumerate() {
                        if $is_present_scalar {
                            rem_byte |= 1 << i;
                            if compute_stats {
                                min_val = min_val.min($pv);
                                max_val = max_val.max($pv);
                            }
                            if let Some(ref mut h) = bloom_hashes {
                                h.insert($bloom_hash($pv));
                            }
                        } else {
                            data_null_count += 1;
                        }
                    }
                    bit_writer.write_bits(rem_byte, rem_chunk.len())?;
                }
            }

            bit_writer.flush()?;

            let has_stats = compute_stats && data_null_count < slice.len();
            Ok(DefLevelResult {
                null_count: data_null_count,
                max: has_stats.then_some(max_val),
                min: has_stats.then_some(min_val),
            })
        }
    };
}

impl_def_levels_simd! {
    ty: i64,
    lanes: 8,
    bytes_per_chunk: 1,
    mask_ty: u8,
    full_mask: 0xFF,
    probe_size: PROBE_SIZE_64,
    bitpack_chunks: BITPACK_CHUNKS_64,
    encode_fn: encode_i64_def_levels,
    encode_tier_fn: encode_i64_def_levels_with_tier,
    bitpack_fn: encode_i64_def_levels_bitpacked,
    scan_task: ScanI64Rle,
    bitpack_task: BitpackI64Block,
    min_init: i64::MAX,
    max_init: i64::MIN,
    max_rle_init: i64::MIN + 1,
    is_present_scalar: |v| v != i64::MIN,
    bloom_hash: hash_native,
    simd_min: |a, b| a.simd_min(b),
    simd_max: |a, b| a.simd_max(b),
    simd_not_null_setup: { let null_val = Simd::<i64, 8>::splat(i64::MIN); },
    simd_not_null: |values| values.simd_ne(null_val)
}

impl_def_levels_simd! {
    ty: i32,
    lanes: 16,
    bytes_per_chunk: 2,
    mask_ty: u16,
    full_mask: 0xFFFF,
    probe_size: PROBE_SIZE_32,
    bitpack_chunks: BITPACK_CHUNKS_32,
    encode_fn: encode_i32_def_levels,
    encode_tier_fn: encode_i32_def_levels_with_tier,
    bitpack_fn: encode_i32_def_levels_bitpacked,
    scan_task: ScanI32Rle,
    bitpack_task: BitpackI32Block,
    min_init: i32::MAX,
    max_init: i32::MIN,
    max_rle_init: i32::MIN + 1,
    is_present_scalar: |v| v != i32::MIN,
    bloom_hash: hash_native,
    simd_min: |a, b| a.simd_min(b),
    simd_max: |a, b| a.simd_max(b),
    simd_not_null_setup: { let null_val = Simd::<i32, 16>::splat(i32::MIN); },
    simd_not_null: |values| values.simd_ne(null_val)
}

impl_def_levels_simd! {
    ty: f64,
    lanes: 8,
    bytes_per_chunk: 1,
    mask_ty: u8,
    full_mask: 0xFF,
    probe_size: PROBE_SIZE_64,
    bitpack_chunks: BITPACK_CHUNKS_64,
    encode_fn: encode_f64_def_levels,
    encode_tier_fn: encode_f64_def_levels_with_tier,
    bitpack_fn: encode_f64_def_levels_bitpacked,
    scan_task: ScanF64Rle,
    bitpack_task: BitpackF64Block,
    min_init: f64::INFINITY,
    max_init: f64::NEG_INFINITY,
    max_rle_init: f64::NEG_INFINITY,
    is_present_scalar: |v| !f64_is_nan(v),
    bloom_hash: hash_f64,
    simd_min: |a, b| min_f64x8(a, b),
    simd_max: |a, b| max_f64x8(a, b),
    simd_not_null_setup: {
        let sign_mask_vec = Simd::<i64, 8>::splat(F64_SIGN_MASK);
        let infinity_vec = Simd::<i64, 8>::splat(F64_INFINITY_BITS);
    },
    simd_not_null: |values| {
        let bits: Simd<i64, 8> = values.to_bits().cast();
        (bits & sign_mask_vec).simd_le(infinity_vec)
    }
}

impl_def_levels_simd! {
    ty: f32,
    lanes: 16,
    bytes_per_chunk: 2,
    mask_ty: u16,
    full_mask: 0xFFFF,
    probe_size: PROBE_SIZE_32,
    bitpack_chunks: BITPACK_CHUNKS_32,
    encode_fn: encode_f32_def_levels,
    encode_tier_fn: encode_f32_def_levels_with_tier,
    bitpack_fn: encode_f32_def_levels_bitpacked,
    scan_task: ScanF32Rle,
    bitpack_task: BitpackF32Block,
    min_init: f32::INFINITY,
    max_init: f32::NEG_INFINITY,
    max_rle_init: f32::NEG_INFINITY,
    is_present_scalar: |v| !f32_is_nan(v),
    bloom_hash: hash_f32,
    simd_min: |a, b| min_f32x16(a, b),
    simd_max: |a, b| max_f32x16(a, b),
    simd_not_null_setup: {
        let sign_mask_vec = Simd::<i32, 16>::splat(F32_SIGN_MASK);
        let infinity_vec = Simd::<i32, 16>::splat(F32_INFINITY_BITS);
    },
    simd_not_null: |values| {
        let bits: Simd<i32, 16> = values.to_bits().cast();
        (bits & sign_mask_vec).simd_le(infinity_vec)
    }
}

// ============================================================================
// SIMD nullable PLAIN compaction (`compress_u64_64` / `compress_u32_64`)
// ============================================================================

macro_rules! impl_pack_non_null_simd {
    (
        ty: $ty:ty,
        raw_ty: $raw_ty:ty,
        width: $width:literal,
        compress_fn: $compress_fn:ident,
        pack_fn: $pack_fn:ident,
        pack_tier_fn: $pack_tier_fn:ident,
        task: $task:ident,
        is_present_scalar: |$pv:ident| $is_present_scalar:expr,
        write_tail: |$tail_dst:ident, $tail_val:ident| $write_tail:expr,
        setup: { $($setup:stmt;)* },
        block_mask: |$simd:ident, $block:ident| $block_mask:expr
    ) => {
        pub(crate) fn $pack_fn(slice: &[$ty], expected_non_null: usize, out: &mut Vec<u8>) {
            $pack_tier_fn(Tier::detect(), slice, expected_non_null, out);
        }

        pub(crate) fn $pack_tier_fn(
            tier: Tier,
            slice: &[$ty],
            expected_non_null: usize,
            out: &mut Vec<u8>,
        ) {
            let start = out.len();
            out.reserve(expected_non_null.saturating_mul($width));
            let cap_elems = (out.capacity() - start) / $width;
            // SAFETY: `start <= out.capacity()`, and the task writes at most `cap_elems` elements.
            let dst = unsafe { out.as_mut_ptr().add(start) };
            let (written, resumed_at) = dispatch(tier, $task { slice, dst, cap_elems });
            // SAFETY: the task initialized `written * $width` bytes starting at `start`.
            unsafe { out.set_len(start + written * $width) };
            if let Some(from) = resumed_at {
                for &$pv in &slice[from..] {
                    if $is_present_scalar {
                        out.extend_from_slice(&$pv.to_le_bytes());
                    }
                }
            }
        }

        struct $task<'a> {
            slice: &'a [$ty],
            dst: *mut u8,
            cap_elems: usize,
        }

        impl SimdTask for $task<'_> {
            type Output = (usize, Option<usize>);

            #[inline(always)]
            fn run<S: Isa>(self, $simd: S) -> (usize, Option<usize>) {
                let Self { slice, dst, cap_elems } = self;
                $($setup)*
                let (blocks, tail) = slice.as_chunks::<64>();
                let mut written = 0usize;
                let mut scratch = [0 as $raw_ty; 64];
                for (bi, $block) in blocks.iter().enumerate() {
                    let mask = $block_mask;
                    if mask == 0 {
                        continue;
                    }
                    let count = mask.count_ones() as usize;
                    if written + 64 <= cap_elems {
                        // SAFETY: `block` holds 64 readable elements and `dst` has >= 64 writable slots.
                        let n = unsafe {
                            $simd.$compress_fn(
                                $block.as_ptr() as *const $raw_ty,
                                mask,
                                dst.add(written * $width) as *mut $raw_ty,
                            )
                        };
                        written += n;
                    } else if written + count <= cap_elems {
                        // SAFETY: `scratch` holds 64 writable elements; only `n == count` are copied.
                        unsafe {
                            let n = $simd.$compress_fn(
                                $block.as_ptr() as *const $raw_ty,
                                mask,
                                scratch.as_mut_ptr(),
                            );
                            ptr::copy_nonoverlapping(
                                scratch.as_ptr() as *const u8,
                                dst.add(written * $width),
                                n * $width,
                            );
                        }
                        written += count;
                    } else {
                        return (written, Some(bi * 64));
                    }
                }
                let tail_start = blocks.len() * 64;
                for (ti, &$pv) in tail.iter().enumerate() {
                    if $is_present_scalar {
                        if written >= cap_elems {
                            return (written, Some(tail_start + ti));
                        }
                        // SAFETY: `written < cap_elems`, so `dst.add(written * $width)` has `$width` writable bytes.
                        unsafe {
                            let $tail_dst = dst.add(written * $width);
                            let $tail_val = $pv;
                            $write_tail;
                        }
                        written += 1;
                    }
                }
                (written, None)
            }
        }
    };
}

impl_pack_non_null_simd! {
    ty: i64,
    raw_ty: u64,
    width: 8,
    compress_fn: compress_u64_64,
    pack_fn: pack_non_null_i64,
    pack_tier_fn: pack_non_null_i64_with_tier,
    task: PackNonNullI64,
    is_present_scalar: |v| v != i64::MIN,
    write_tail: |dst, val| (dst as *mut i64).write_unaligned(val),
    setup: {},
    block_mask: |simd, block| simd.non_null_mask_i64_64(block)
}

impl_pack_non_null_simd! {
    ty: i32,
    raw_ty: u32,
    width: 4,
    compress_fn: compress_u32_64,
    pack_fn: pack_non_null_i32,
    pack_tier_fn: pack_non_null_i32_with_tier,
    task: PackNonNullI32,
    is_present_scalar: |v| v != i32::MIN,
    write_tail: |dst, val| (dst as *mut i32).write_unaligned(val),
    setup: {},
    block_mask: |simd, block| simd.non_null_mask_i32_64(block)
}

impl_pack_non_null_simd! {
    ty: f64,
    raw_ty: u64,
    width: 8,
    compress_fn: compress_u64_64,
    pack_fn: pack_non_null_f64,
    pack_tier_fn: pack_non_null_f64_with_tier,
    task: PackNonNullF64,
    is_present_scalar: |v| !f64_is_nan(v),
    write_tail: |dst, val| (dst as *mut u64).write_unaligned(val.to_bits()),
    setup: {
        let sign_mask = Simd::<i64, 8>::splat(F64_SIGN_MASK);
        let inf_bits = Simd::<i64, 8>::splat(F64_INFINITY_BITS);
    },
    block_mask: |simd, block| {
        let mut mask = 0u64;
        for (i, chunk) in block.as_chunks::<8>().0.iter().enumerate() {
            let values = Simd::<f64, 8>::from_array(*chunk);
            let bits: Simd<i64, 8> = values.to_bits().cast();
            mask |= (bits & sign_mask).simd_le(inf_bits).to_bitmask() << (i * 8);
        }
        mask
    }
}

impl_pack_non_null_simd! {
    ty: f32,
    raw_ty: u32,
    width: 4,
    compress_fn: compress_u32_64,
    pack_fn: pack_non_null_f32,
    pack_tier_fn: pack_non_null_f32_with_tier,
    task: PackNonNullF32,
    is_present_scalar: |v| !f32_is_nan(v),
    write_tail: |dst, val| (dst as *mut u32).write_unaligned(val.to_bits()),
    setup: {
        let sign_mask = Simd::<i32, 16>::splat(F32_SIGN_MASK);
        let inf_bits = Simd::<i32, 16>::splat(F32_INFINITY_BITS);
    },
    block_mask: |simd, block| {
        let mut mask = 0u64;
        for (i, chunk) in block.as_chunks::<16>().0.iter().enumerate() {
            let values = Simd::<f32, 16>::from_array(*chunk);
            let bits: Simd<i32, 16> = values.to_bits().cast();
            mask |= (bits & sign_mask).simd_le(inf_bits).to_bitmask() << (i * 16);
        }
        mask
    }
}

/// Writes the hybrid RLE bitpacked header.
/// Format: ULEB128 encoded value where (value >> 1) is the number of 8-value groups,
/// and (value & 1) == 1 indicates bitpacked encoding.
#[inline]
fn write_bitpacked_header<W: Write>(writer: &mut W, num_values: usize) -> std::io::Result<()> {
    let num_groups = num_values.div_ceil(8);
    let header = ((num_groups as u64) << 1) | 1;
    let mut value = header;
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        writer.write_all(&[byte])?;
        if value == 0 {
            break;
        }
    }
    Ok(())
}

/// Writes RLE encoding for "all values present" (all definition levels = 1).
#[inline]
fn write_rle_all_ones<W: Write>(writer: &mut W, count: usize) -> std::io::Result<()> {
    write_rle_value(writer, count, 0x01)
}

/// Writes RLE encoding for "all values null" (all definition levels = 0).
#[inline]
fn write_rle_all_zeros<W: Write>(writer: &mut W, count: usize) -> std::io::Result<()> {
    write_rle_value(writer, count, 0x00)
}

/// Writes RLE encoding with a given repeated value.
#[inline]
fn write_rle_value<W: Write>(writer: &mut W, count: usize, value_byte: u8) -> std::io::Result<()> {
    let header = (count as u64) << 1;
    let mut value = header;
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        writer.write_all(&[byte])?;
        if value == 0 {
            break;
        }
    }
    writer.write_all(&[value_byte])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet2::encoding::hybrid_rle::{Decoder, HybridEncoded};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// Helper to decode definition levels from the encoded buffer.
    /// Returns a Vec<bool> where true = present, false = null.
    fn decode_def_levels(buffer: &[u8], num_values: usize) -> Vec<bool> {
        let mut decoder = Decoder::new(buffer, 1);
        let mut result = Vec::with_capacity(num_values);

        while result.len() < num_values {
            match decoder.next() {
                Some(Ok(HybridEncoded::Bitpacked(packed))) => {
                    // Decode bitpacked values
                    for byte in packed {
                        for bit in 0..8 {
                            if result.len() < num_values {
                                result.push((byte >> bit) & 1 == 1);
                            }
                        }
                    }
                }
                Some(Ok(HybridEncoded::Rle(value_bytes, count))) => {
                    // For 1-bit values, the value is in the first byte
                    let val = !value_bytes.is_empty() && value_bytes[0] != 0;
                    for _ in 0..count.min(num_values - result.len()) {
                        result.push(val);
                    }
                }
                _ => break,
            }
        }
        result.truncate(num_values);
        result
    }

    // ==========================================================================
    // i64 tests
    // ==========================================================================

    #[test]
    fn test_i64_no_nulls_no_column_top() {
        let data: Vec<i64> = (0..100).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(99));

        // Verify decoding - RLE encoding for all ones
        let decoded = decode_def_levels(&buffer, 100);
        assert_eq!(decoded.len(), 100);
        assert!(decoded.iter().all(|&x| x), "All values should be present");
    }

    #[test]
    fn test_i64_no_nulls_no_stats() {
        let data: Vec<i64> = (0..100).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, false, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    #[test]
    fn test_i64_all_nulls() {
        let data: Vec<i64> = vec![i64::MIN; 100];
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 100);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);

        let decoded = decode_def_levels(&buffer, 100);
        assert!(decoded.iter().all(|&x| !x), "All values should be null");
    }

    #[test]
    fn test_i64_with_nulls() {
        let mut data: Vec<i64> = (0..100).collect();
        data[10] = i64::MIN;
        data[50] = i64::MIN;
        data[99] = i64::MIN;

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 3);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(98));

        let decoded = decode_def_levels(&buffer, 100);
        assert!(!decoded[10], "Index 10 should be null");
        assert!(!decoded[50], "Index 50 should be null");
        assert!(!decoded[99], "Index 99 should be null");
        assert!(decoded[0], "Index 0 should be present");
        assert!(decoded[11], "Index 11 should be present");
    }

    #[test]
    fn test_i64_with_column_top_no_nulls() {
        let data: Vec<i64> = (0..50).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 10, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(49));

        let decoded = decode_def_levels(&buffer, 60);
        // First 10 should be null (column_top)
        for (i, &present) in decoded[..10].iter().enumerate() {
            assert!(!present, "Column top index {} should be null", i);
        }
        // Rest should be present
        for (i, &present) in decoded[10..60].iter().enumerate() {
            assert!(present, "Data index {} should be present", i + 10);
        }
    }

    #[test]
    fn test_i64_with_column_top_with_nulls() {
        let mut data: Vec<i64> = (0..50).collect();
        data[5] = i64::MIN;
        data[25] = i64::MIN;

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 10, true, None).unwrap();

        assert_eq!(result.null_count, 2);

        let decoded = decode_def_levels(&buffer, 60);
        // First 10 are column_top nulls
        for (i, &val) in decoded[..10].iter().enumerate() {
            assert!(!val, "Column top index {} should be null", i);
        }
        // Index 15 (10 + 5) and 35 (10 + 25) should be null in data
        assert!(!decoded[15], "Data null at index 15");
        assert!(!decoded[35], "Data null at index 35");
    }

    #[test]
    fn test_i64_all_column_top() {
        let data: Vec<i64> = vec![];
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 20, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);

        let decoded = decode_def_levels(&buffer, 20);
        assert!(decoded.iter().all(|&x| !x), "All column_top should be null");
    }

    #[test]
    fn test_i64_empty() {
        let data: Vec<i64> = vec![];
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    #[test]
    fn test_i64_single_element() {
        let data = vec![42i64];
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(42));
        assert_eq!(result.max, Some(42));

        let decoded = decode_def_levels(&buffer, 1);
        assert!(decoded[0]);
    }

    #[test]
    fn test_i64_single_null() {
        let data = vec![i64::MIN];
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    #[test]
    fn test_i64_exact_simd_chunk_size() {
        // Exact multiple of 8 (SIMD chunk size for i64)
        let data: Vec<i64> = (0..64).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(63));

        let decoded = decode_def_levels(&buffer, 64);
        assert!(decoded.iter().all(|&x| x));
    }

    #[test]
    fn test_i64_remainder_handling() {
        // 67 elements = 8 * 8 + 3 remainder
        let data: Vec<i64> = (0..67).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.max, Some(66));

        let decoded = decode_def_levels(&buffer, 67);
        assert_eq!(decoded.len(), 67);
        assert!(decoded.iter().all(|&x| x));
    }

    #[test]
    fn test_i64_null_in_remainder() {
        // 67 elements, null in remainder
        let mut data: Vec<i64> = (0..67).collect();
        data[65] = i64::MIN; // In the remainder portion

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);

        let decoded = decode_def_levels(&buffer, 67);
        assert!(!decoded[65]);
        assert!(decoded[64]);
        assert!(decoded[66]);
    }

    #[test]
    fn test_i64_column_top_partial_byte() {
        // column_top = 3 (not byte-aligned), data = 10 elements
        let data: Vec<i64> = (0..10).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 3, true, None).unwrap();

        assert_eq!(result.null_count, 0);

        let decoded = decode_def_levels(&buffer, 13);
        assert!(!decoded[0]);
        assert!(!decoded[1]);
        assert!(!decoded[2]);
        for (i, &val) in decoded[3..13].iter().enumerate() {
            assert!(val, "Index {} should be present", i + 3);
        }
    }

    #[test]
    fn test_i64_large_data() {
        let data: Vec<i64> = (0..10000).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(9999));
    }

    #[test]
    fn test_i64_alternating_nulls() {
        let data: Vec<i64> = (0..100)
            .map(|i| if i % 2 == 0 { i } else { i64::MIN })
            .collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 50);

        let decoded = decode_def_levels(&buffer, 100);
        for (i, &present) in decoded.iter().enumerate() {
            assert_eq!(present, i % 2 == 0, "Index {} mismatch", i);
        }
    }

    // ==========================================================================
    // i32 tests
    // ==========================================================================

    #[test]
    fn test_i32_no_nulls_no_column_top() {
        let data: Vec<i32> = (0..100).collect();
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(99));

        let decoded = decode_def_levels(&buffer, 100);
        assert!(decoded.iter().all(|&x| x));
    }

    #[test]
    fn test_i32_all_nulls() {
        let data: Vec<i32> = vec![i32::MIN; 100];
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 100);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    #[test]
    fn test_i32_with_nulls() {
        let mut data: Vec<i32> = (0..100).collect();
        data[5] = i32::MIN;
        data[50] = i32::MIN;
        data[95] = i32::MIN;

        let mut buffer = Vec::new();
        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 3);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(99));

        let decoded = decode_def_levels(&buffer, 100);
        assert!(!decoded[5]);
        assert!(!decoded[50]);
        assert!(!decoded[95]);
    }

    #[test]
    fn test_i32_with_column_top() {
        let data: Vec<i32> = (0..50).collect();
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 15, true, None).unwrap();

        assert_eq!(result.null_count, 0);

        let decoded = decode_def_levels(&buffer, 65);
        for (i, &val) in decoded[..15].iter().enumerate() {
            assert!(!val, "Column top index {} should be null", i);
        }
        for (i, &val) in decoded[15..65].iter().enumerate() {
            assert!(val, "Data index {} should be present", i + 15);
        }
    }

    #[test]
    fn test_i32_all_column_top() {
        let data: Vec<i32> = vec![];
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 25, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    #[test]
    fn test_i32_exact_simd_chunk_size() {
        // Exact multiple of 16 (SIMD chunk size for i32)
        let data: Vec<i32> = (0..64).collect();
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(63));
    }

    #[test]
    fn test_i32_remainder_handling() {
        // 67 elements = 4 * 16 + 3 remainder
        let data: Vec<i32> = (0..67).collect();
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.max, Some(66));

        let decoded = decode_def_levels(&buffer, 67);
        assert_eq!(decoded.len(), 67);
    }

    #[test]
    fn test_i32_column_top_partial_byte() {
        let data: Vec<i32> = (0..10).collect();
        let mut buffer = Vec::new();

        let _result = encode_i32_def_levels(&mut buffer, &data, 5, true, None).unwrap();

        let decoded = decode_def_levels(&buffer, 15);
        for &val in &decoded[..5] {
            assert!(!val);
        }
        for &val in &decoded[5..15] {
            assert!(val);
        }
    }

    #[test]
    fn test_i32_no_stats() {
        let data: Vec<i32> = (0..100).collect();
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 0, false, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    // ==========================================================================
    // f64 tests
    // ==========================================================================

    #[test]
    fn test_f64_no_nulls_no_column_top() {
        let data: Vec<f64> = (0..100).map(|x| x as f64).collect();
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0.0));
        assert_eq!(result.max, Some(99.0));

        let decoded = decode_def_levels(&buffer, 100);
        assert!(decoded.iter().all(|&x| x));
    }

    #[test]
    fn test_f64_all_nulls() {
        let data: Vec<f64> = vec![f64::NAN; 100];
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 100);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    #[test]
    fn test_f64_with_nans() {
        let mut data: Vec<f64> = (0..100).map(|x| x as f64).collect();
        data[10] = f64::NAN;
        data[50] = f64::NAN;
        data[99] = f64::NAN;

        let mut buffer = Vec::new();
        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 3);
        assert_eq!(result.min, Some(0.0));
        assert_eq!(result.max, Some(98.0));

        let decoded = decode_def_levels(&buffer, 100);
        assert!(!decoded[10]);
        assert!(!decoded[50]);
        assert!(!decoded[99]);
    }

    #[test]
    fn test_f64_with_column_top() {
        let data: Vec<f64> = (0..50).map(|x| x as f64).collect();
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 10, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0.0));
        assert_eq!(result.max, Some(49.0));

        let decoded = decode_def_levels(&buffer, 60);
        for &val in &decoded[..10] {
            assert!(!val);
        }
        for &val in &decoded[10..60] {
            assert!(val);
        }
    }

    #[test]
    fn test_f64_all_column_top() {
        let data: Vec<f64> = vec![];
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 20, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    #[test]
    fn test_f64_special_values() {
        let data = vec![f64::NEG_INFINITY, -1.0, 0.0, 1.0, f64::INFINITY, f64::NAN];
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(result.min, Some(f64::NEG_INFINITY));
        assert_eq!(result.max, Some(f64::INFINITY));

        let decoded = decode_def_levels(&buffer, 6);
        assert!(decoded[0]); // NEG_INFINITY
        assert!(decoded[4]); // INFINITY
        assert!(!decoded[5]); // NAN
    }

    #[test]
    fn test_f64_negative_nan() {
        // Negative NaN has different bit pattern
        let neg_nan = f64::from_bits(0xFFF8000000000000);
        assert!(neg_nan.is_nan());

        let data = vec![1.0, neg_nan, 3.0];
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);

        let decoded = decode_def_levels(&buffer, 3);
        assert!(!decoded[1]);
    }

    #[test]
    fn test_f64_exact_simd_chunk_size() {
        let data: Vec<f64> = (0..64).map(|x| x as f64).collect();
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.max, Some(63.0));
    }

    #[test]
    fn test_f64_remainder_handling() {
        let data: Vec<f64> = (0..67).map(|x| x as f64).collect();
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);

        let decoded = decode_def_levels(&buffer, 67);
        assert_eq!(decoded.len(), 67);
    }

    #[test]
    fn test_f64_no_stats() {
        let data: Vec<f64> = (0..100).map(|x| x as f64).collect();
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 0, false, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    // ==========================================================================
    // f32 tests
    // ==========================================================================

    #[test]
    fn test_f32_no_nulls_no_column_top() {
        let data: Vec<f32> = (0..100).map(|x| x as f32).collect();
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0.0));
        assert_eq!(result.max, Some(99.0));
    }

    #[test]
    fn test_f32_all_nulls() {
        let data: Vec<f32> = vec![f32::NAN; 100];
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 100);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    #[test]
    fn test_f32_with_nans() {
        let mut data: Vec<f32> = (0..100).map(|x| x as f32).collect();
        data[10] = f32::NAN;
        data[50] = f32::NAN;
        data[95] = f32::NAN;

        let mut buffer = Vec::new();
        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 3);

        let decoded = decode_def_levels(&buffer, 100);
        assert!(!decoded[10]);
        assert!(!decoded[50]);
        assert!(!decoded[95]);
    }

    #[test]
    fn test_f32_with_column_top() {
        let data: Vec<f32> = (0..50).map(|x| x as f32).collect();
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 15, true, None).unwrap();

        assert_eq!(result.null_count, 0);

        let decoded = decode_def_levels(&buffer, 65);
        for &val in &decoded[..15] {
            assert!(!val);
        }
        for &val in &decoded[15..65] {
            assert!(val);
        }
    }

    #[test]
    fn test_f32_all_column_top() {
        let data: Vec<f32> = vec![];
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 25, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    #[test]
    fn test_f32_special_values() {
        let data = vec![
            f32::NEG_INFINITY,
            -1.0f32,
            0.0f32,
            1.0f32,
            f32::INFINITY,
            f32::NAN,
        ];
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(result.min, Some(f32::NEG_INFINITY));
        assert_eq!(result.max, Some(f32::INFINITY));
    }

    #[test]
    fn test_f32_exact_simd_chunk_size() {
        // Exact multiple of 16 (SIMD chunk size for f32)
        let data: Vec<f32> = (0..64).map(|x| x as f32).collect();
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.max, Some(63.0));
    }

    #[test]
    fn test_f32_remainder_handling() {
        let data: Vec<f32> = (0..67).map(|x| x as f32).collect();
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);

        let decoded = decode_def_levels(&buffer, 67);
        assert_eq!(decoded.len(), 67);
    }

    #[test]
    fn test_f32_column_top_partial_byte() {
        let data: Vec<f32> = (0..10).map(|x| x as f32).collect();
        let mut buffer = Vec::new();

        let _result = encode_f32_def_levels(&mut buffer, &data, 5, true, None).unwrap();

        let decoded = decode_def_levels(&buffer, 15);
        for &val in &decoded[..5] {
            assert!(!val);
        }
        for &val in &decoded[5..15] {
            assert!(val);
        }
    }

    #[test]
    fn test_f32_no_stats() {
        let data: Vec<f32> = (0..100).map(|x| x as f32).collect();
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, false, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
    }

    // ==========================================================================
    // Header encoding tests
    // ==========================================================================

    #[test]
    fn test_bitpacked_header_small() {
        let mut buffer = Vec::new();
        write_bitpacked_header(&mut buffer, 8).unwrap();

        // 8 values = 1 group of 8
        // Header = (1 << 1) | 1 = 3
        assert_eq!(buffer, vec![3]);
    }

    #[test]
    fn test_bitpacked_header_medium() {
        let mut buffer = Vec::new();
        write_bitpacked_header(&mut buffer, 100).unwrap();

        // 100 values = ceil(100/8) = 13 groups
        // Header = (13 << 1) | 1 = 27
        assert_eq!(buffer, vec![27]);
    }

    #[test]
    fn test_bitpacked_header_large() {
        let mut buffer = Vec::new();
        write_bitpacked_header(&mut buffer, 1000).unwrap();

        // 1000 values = ceil(1000/8) = 125 groups
        // Header = (125 << 1) | 1 = 251
        assert_eq!(buffer, vec![251, 1]);
    }

    #[test]
    fn test_rle_all_ones_small() {
        let mut buffer = Vec::new();
        write_rle_all_ones(&mut buffer, 100).unwrap();

        // Header = 100 << 1 = 200, then value byte = 1
        assert_eq!(buffer, vec![200, 1, 1]);
    }

    #[test]
    fn test_rle_all_ones_large() {
        let mut buffer = Vec::new();
        write_rle_all_ones(&mut buffer, 10000).unwrap();

        // Header = 10000 << 1 = 20000 in ULEB128
        // 20000 = 0x4E20, ULEB128 = [0xA0, 0x9C, 0x01]
        // Then value byte = 1
        assert!(buffer.len() >= 3);
        assert_eq!(*buffer.last().unwrap(), 1);
    }

    // ==========================================================================
    // Edge case tests
    // ==========================================================================

    #[test]
    fn test_mixed_column_top_and_null_boundary() {
        // column_top = 7 (leaves 1 bit in partial byte)
        // data has null at position 0 (bit position 7 in the byte)
        let mut data: Vec<i64> = (0..10).collect();
        data[0] = i64::MIN;

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 7, true, None).unwrap();

        assert_eq!(result.null_count, 1);

        let decoded = decode_def_levels(&buffer, 17);
        // First 7 are column_top (null)
        for (i, &val) in decoded[..7].iter().enumerate() {
            assert!(!val, "Column top at {} should be null", i);
        }
        // Index 7 is data[0] which is null
        assert!(!decoded[7], "Data null at index 7");
        // Rest should be present
        for (i, &val) in decoded[8..17].iter().enumerate() {
            assert!(val, "Data at {} should be present", i + 8);
        }
    }

    #[test]
    fn test_column_top_exactly_byte_aligned() {
        // column_top = 16 (exactly 2 bytes)
        let data: Vec<i64> = (0..10).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 16, true, None).unwrap();

        assert_eq!(result.null_count, 0);

        let decoded = decode_def_levels(&buffer, 26);
        for &val in &decoded[..16] {
            assert!(!val);
        }
        for &val in &decoded[16..26] {
            assert!(val);
        }
    }

    #[test]
    fn test_all_first_chunk_null_rest_present() {
        // First 8 values null, rest present
        let mut data: Vec<i64> = (0..20).collect();
        for val in &mut data[..8] {
            *val = i64::MIN;
        }

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 8);
        assert_eq!(result.min, Some(8));
        assert_eq!(result.max, Some(19));
    }

    #[test]
    fn test_stats_with_negative_values() {
        let data: Vec<i64> = (-50..50).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(-50));
        assert_eq!(result.max, Some(49));
    }

    #[test]
    fn test_f64_stats_with_negative_values() {
        let data: Vec<f64> = (-50..50).map(|x| x as f64).collect();
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(-50.0));
        assert_eq!(result.max, Some(49.0));
    }

    // ==========================================================================
    // Fast path (RLE) verification tests
    // ==========================================================================

    #[test]
    fn test_i32_rle_fast_path_used() {
        // No nulls, no column_top - should use compact RLE encoding
        let data: Vec<i32> = (0..1000).collect();
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(999));
        // RLE encoding for 1000 "all present" should be very compact
        // Header (ULEB128 of 2000) + value byte (0x01) = ~3 bytes
        assert!(
            buffer.len() < 10,
            "RLE should be compact, got {} bytes",
            buffer.len()
        );

        // Verify decoded values - all should be present
        let decoded = decode_def_levels(&buffer, 1000);
        assert_eq!(decoded.len(), 1000);
        assert!(decoded.iter().all(|&x| x), "All values should be present");
    }

    #[test]
    fn test_i32_bitpacked_slow_path_used() {
        // Has nulls - should use bitpacked encoding
        let mut data: Vec<i32> = (0..1000).collect();
        data[500] = i32::MIN;
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(999));
        // Bitpacked encoding: header + ceil(1000/8) = header + 125 bytes
        assert!(
            buffer.len() > 100,
            "Bitpacked should be larger, got {} bytes",
            buffer.len()
        );

        // Verify decoded values
        let decoded = decode_def_levels(&buffer, 1000);
        assert!(!decoded[500], "Index 500 should be null");
        assert!(decoded[499], "Index 499 should be present");
        assert!(decoded[501], "Index 501 should be present");
    }

    #[test]
    fn test_f32_rle_fast_path_used() {
        // No nulls, no column_top - should use compact RLE encoding
        let data: Vec<f32> = (0..1000).map(|x| x as f32).collect();
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0.0));
        assert_eq!(result.max, Some(999.0));
        assert!(
            buffer.len() < 10,
            "RLE should be compact, got {} bytes",
            buffer.len()
        );

        // Verify decoded values
        let decoded = decode_def_levels(&buffer, 1000);
        assert_eq!(decoded.len(), 1000);
        assert!(decoded.iter().all(|&x| x), "All values should be present");
    }

    #[test]
    fn test_f32_bitpacked_slow_path_used() {
        // Has NaN - should use bitpacked encoding
        let mut data: Vec<f32> = (0..1000).map(|x| x as f32).collect();
        data[500] = f32::NAN;
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(result.min, Some(0.0));
        assert_eq!(result.max, Some(999.0));
        assert!(
            buffer.len() > 100,
            "Bitpacked should be larger, got {} bytes",
            buffer.len()
        );

        // Verify decoded values
        let decoded = decode_def_levels(&buffer, 1000);
        assert!(!decoded[500], "Index 500 should be null (NaN)");
        assert!(decoded[499], "Index 499 should be present");
        assert!(decoded[501], "Index 501 should be present");
    }

    #[test]
    fn test_i64_rle_fast_path_used() {
        let data: Vec<i64> = (0..1000).collect();
        let mut buffer = Vec::new();

        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(999));
        assert!(
            buffer.len() < 10,
            "RLE should be compact, got {} bytes",
            buffer.len()
        );

        // Verify decoded values
        let decoded = decode_def_levels(&buffer, 1000);
        assert_eq!(decoded.len(), 1000);
        assert!(decoded.iter().all(|&x| x), "All values should be present");
    }

    #[test]
    fn test_f64_rle_fast_path_used() {
        let data: Vec<f64> = (0..1000).map(|x| x as f64).collect();
        let mut buffer = Vec::new();

        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0.0));
        assert_eq!(result.max, Some(999.0));
        assert!(
            buffer.len() < 10,
            "RLE should be compact, got {} bytes",
            buffer.len()
        );

        // Verify decoded values
        let decoded = decode_def_levels(&buffer, 1000);
        assert_eq!(decoded.len(), 1000);
        assert!(decoded.iter().all(|&x| x), "All values should be present");
    }

    #[test]
    fn test_i32_stats_with_negative_values() {
        let data: Vec<i32> = (-50..50).collect();
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(-50));
        assert_eq!(result.max, Some(49));

        // Verify decoded values
        let decoded = decode_def_levels(&buffer, 100);
        assert!(decoded.iter().all(|&x| x), "All values should be present");
    }

    #[test]
    fn test_f32_stats_with_negative_values() {
        let data: Vec<f32> = (-50..50).map(|x| x as f32).collect();
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(-50.0));
        assert_eq!(result.max, Some(49.0));

        // Verify decoded values
        let decoded = decode_def_levels(&buffer, 100);
        assert!(decoded.iter().all(|&x| x), "All values should be present");
    }

    #[test]
    fn test_i32_fast_path_large_data() {
        let data: Vec<i32> = (0..100000).collect();
        let mut buffer = Vec::new();

        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(99999));
        // RLE should still be compact even for large data
        assert!(
            buffer.len() < 20,
            "RLE should be compact, got {} bytes",
            buffer.len()
        );

        // Verify decoded values
        let decoded = decode_def_levels(&buffer, 100000);
        assert_eq!(decoded.len(), 100000);
        assert!(decoded.iter().all(|&x| x), "All values should be present");
    }

    #[test]
    fn test_f32_fast_path_large_data() {
        let data: Vec<f32> = (0..100000).map(|x| x as f32).collect();
        let mut buffer = Vec::new();

        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0.0));
        assert_eq!(result.max, Some(99999.0));
        assert!(
            buffer.len() < 20,
            "RLE should be compact, got {} bytes",
            buffer.len()
        );

        // Verify decoded values
        let decoded = decode_def_levels(&buffer, 100000);
        assert_eq!(decoded.len(), 100000);
        assert!(decoded.iter().all(|&x| x), "All values should be present");
    }

    // ==========================================================================
    // Probe-based early exit tests
    // ==========================================================================

    #[test]
    fn test_i64_probe_early_exit_mixed_in_probe() {
        // Data larger than probe size (128), with null in probe region
        let mut data: Vec<i64> = (0..500).collect();
        data[50] = i64::MIN; // Null in probe region

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        let decoded = decode_def_levels(&buffer, 500);
        assert!(!decoded[50]);
        assert!(decoded[49]);
        assert!(decoded[51]);
    }

    #[test]
    fn test_i64_probe_all_not_null_continue_all_not_null() {
        // Data larger than probe size, all valid
        let data: Vec<i64> = (0..500).collect();

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(499));
        // Should use RLE encoding
        assert!(buffer.len() < 10, "RLE should be compact");

        let decoded = decode_def_levels(&buffer, 500);
        assert!(decoded.iter().all(|&x| x));
    }

    #[test]
    fn test_i64_probe_all_not_null_but_null_after_probe() {
        // Probe shows all valid, but null found after probe region
        let mut data: Vec<i64> = (0..500).collect();
        data[200] = i64::MIN; // Null after probe region (128)

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        let decoded = decode_def_levels(&buffer, 500);
        assert!(!decoded[200]);
    }

    #[test]
    fn test_i64_all_null_small_slice() {
        // Below probe threshold, all null
        let data: Vec<i64> = vec![i64::MIN; 50];

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 50);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
        // Should use RLE encoding
        assert!(buffer.len() < 10, "RLE all-zeros should be compact");

        let decoded = decode_def_levels(&buffer, 50);
        assert!(decoded.iter().all(|&x| !x));
    }

    #[test]
    fn test_i64_all_null_large_slice() {
        // Above probe threshold, all null
        let data: Vec<i64> = vec![i64::MIN; 500];

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 500);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);
        assert!(buffer.len() < 10, "RLE all-zeros should be compact");

        let decoded = decode_def_levels(&buffer, 500);
        assert!(decoded.iter().all(|&x| !x));
    }

    #[test]
    fn test_i64_probe_all_null_but_valid_after_probe() {
        // Probe shows all null, but valid value found after probe region
        let mut data: Vec<i64> = vec![i64::MIN; 500];
        data[200] = 42; // Valid value after probe region

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 499);
        let decoded = decode_def_levels(&buffer, 500);
        assert!(decoded[200]);
        assert!(!decoded[199]);
        assert!(!decoded[201]);
    }

    #[test]
    fn test_i32_probe_early_exit_mixed_in_probe() {
        // Data larger than probe size (256), with null in probe region
        let mut data: Vec<i32> = (0..1000).collect();
        data[100] = i32::MIN;

        let mut buffer = Vec::new();
        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        let decoded = decode_def_levels(&buffer, 1000);
        assert!(!decoded[100]);
    }

    #[test]
    fn test_i32_all_null_large_slice() {
        let data: Vec<i32> = vec![i32::MIN; 1000];

        let mut buffer = Vec::new();
        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1000);
        assert!(buffer.len() < 10, "RLE all-zeros should be compact");

        let decoded = decode_def_levels(&buffer, 1000);
        assert!(decoded.iter().all(|&x| !x));
    }

    #[test]
    fn test_i32_probe_all_null_but_valid_after_probe() {
        let mut data: Vec<i32> = vec![i32::MIN; 1000];
        data[500] = 42;

        let mut buffer = Vec::new();
        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 999);
        let decoded = decode_def_levels(&buffer, 1000);
        assert!(decoded[500]);
    }

    #[test]
    fn test_f64_probe_early_exit_mixed_in_probe() {
        let mut data: Vec<f64> = (0..500).map(|x| x as f64).collect();
        data[50] = f64::NAN;

        let mut buffer = Vec::new();
        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        let decoded = decode_def_levels(&buffer, 500);
        assert!(!decoded[50]);
    }

    #[test]
    fn test_f64_all_null_large_slice() {
        let data: Vec<f64> = vec![f64::NAN; 500];

        let mut buffer = Vec::new();
        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 500);
        assert!(buffer.len() < 10, "RLE all-zeros should be compact");

        let decoded = decode_def_levels(&buffer, 500);
        assert!(decoded.iter().all(|&x| !x));
    }

    #[test]
    fn test_f64_probe_all_null_but_valid_after_probe() {
        let mut data: Vec<f64> = vec![f64::NAN; 500];
        data[200] = 42.0;

        let mut buffer = Vec::new();
        let result = encode_f64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 499);
        let decoded = decode_def_levels(&buffer, 500);
        assert!(decoded[200]);
    }

    #[test]
    fn test_f32_probe_early_exit_mixed_in_probe() {
        let mut data: Vec<f32> = (0..1000).map(|x| x as f32).collect();
        data[100] = f32::NAN;

        let mut buffer = Vec::new();
        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        let decoded = decode_def_levels(&buffer, 1000);
        assert!(!decoded[100]);
    }

    #[test]
    fn test_f32_all_null_large_slice() {
        let data: Vec<f32> = vec![f32::NAN; 1000];

        let mut buffer = Vec::new();
        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1000);
        assert!(buffer.len() < 10, "RLE all-zeros should be compact");

        let decoded = decode_def_levels(&buffer, 1000);
        assert!(decoded.iter().all(|&x| !x));
    }

    #[test]
    fn test_f32_probe_all_null_but_valid_after_probe() {
        let mut data: Vec<f32> = vec![f32::NAN; 1000];
        data[500] = 42.0;

        let mut buffer = Vec::new();
        let result = encode_f32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 999);
        let decoded = decode_def_levels(&buffer, 1000);
        assert!(decoded[500]);
    }

    // ==========================================================================
    // RLE all-zeros encoding tests
    // ==========================================================================

    #[test]
    fn test_rle_all_zeros_header() {
        let mut buffer = Vec::new();
        write_rle_all_zeros(&mut buffer, 100).unwrap();

        // Header = 100 << 1 = 200, then value byte = 0
        assert_eq!(buffer, vec![200, 1, 0]);
    }

    #[test]
    fn test_rle_all_zeros_decoding() {
        let mut buffer = Vec::new();
        write_rle_all_zeros(&mut buffer, 100).unwrap();

        let decoded = decode_def_levels(&buffer, 100);
        assert_eq!(decoded.len(), 100);
        assert!(decoded.iter().all(|&x| !x), "All should be null");
    }

    // ==========================================================================
    // Edge cases for probe boundary
    // ==========================================================================

    #[test]
    fn test_i64_exactly_probe_size_all_not_null() {
        // Exactly 128 elements (probe size for 64-bit)
        let data: Vec<i64> = (0..128).collect();

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert!(buffer.len() < 10);
    }

    #[test]
    fn test_i64_exactly_probe_size_all_null() {
        let data: Vec<i64> = vec![i64::MIN; 128];

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 128);
        assert!(buffer.len() < 10);
    }

    #[test]
    fn test_i64_probe_size_plus_one_all_not_null() {
        // 129 elements - just over probe threshold
        let data: Vec<i64> = (0..129).collect();

        let mut buffer = Vec::new();
        let result = encode_i64_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert!(buffer.len() < 10);

        let decoded = decode_def_levels(&buffer, 129);
        assert!(decoded.iter().all(|&x| x));
    }

    #[test]
    fn test_i32_exactly_probe_size_all_not_null() {
        // Exactly 256 elements (probe size for 32-bit)
        let data: Vec<i32> = (0..256).collect();

        let mut buffer = Vec::new();
        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 0);
        assert!(buffer.len() < 10);
    }

    #[test]
    fn test_i32_null_at_probe_boundary() {
        // Null exactly at position 255 (last element of probe)
        let mut data: Vec<i32> = (0..500).collect();
        data[255] = i32::MIN;

        let mut buffer = Vec::new();
        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        let decoded = decode_def_levels(&buffer, 500);
        assert!(!decoded[255]);
    }

    #[test]
    fn test_i32_null_just_after_probe() {
        // Null at position 256 (first element after probe)
        let mut data: Vec<i32> = (0..500).collect();
        data[256] = i32::MIN;

        let mut buffer = Vec::new();
        let result = encode_i32_def_levels(&mut buffer, &data, 0, true, None).unwrap();

        assert_eq!(result.null_count, 1);
        let decoded = decode_def_levels(&buffer, 500);
        assert!(!decoded[256]);
    }

    #[test]
    fn test_i64_bloom_filter_rle_path() {
        // RLE fast path: all values present (no nulls)
        let data: Vec<i64> = (0..100).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, Some(0));
        assert_eq!(result.max, Some(99));

        // Verify all values are in the bloom filter
        assert_eq!(bloom_hashes.len(), 100);
        for val in &data {
            assert!(
                bloom_hashes.contains(&hash_native(*val)),
                "Bloom filter should contain hash for value {}",
                val
            );
        }
    }

    #[test]
    fn test_i64_bloom_filter_bitpacked_path() {
        // Bitpacked slow path: has nulls
        let mut data: Vec<i64> = (0..100).collect();
        data[10] = i64::MIN; // null
        data[50] = i64::MIN; // null

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 2);

        // Should have 98 unique hashes (100 - 2 nulls)
        assert_eq!(bloom_hashes.len(), 98);

        // Verify non-null values are in bloom filter
        for (i, val) in data.iter().enumerate() {
            if i != 10 && i != 50 {
                assert!(
                    bloom_hashes.contains(&hash_native(*val)),
                    "Bloom filter should contain hash for value {}",
                    val
                );
            }
        }

        // Verify null sentinel is NOT in bloom filter
        assert!(
            !bloom_hashes.contains(&hash_native(i64::MIN)),
            "Bloom filter should not contain null sentinel"
        );
    }

    #[test]
    fn test_i64_bloom_filter_with_column_top() {
        // Column top nulls should not be included in bloom hashes
        let data: Vec<i64> = (0..50).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 20, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        // Should only have hashes for the 50 data values, not column_top
        assert_eq!(bloom_hashes.len(), 50);
    }

    #[test]
    fn test_i64_bloom_filter_no_stats() {
        // Bloom filter collection without stats computation
        let data: Vec<i64> = (0..100).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, false, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(result.min, None);
        assert_eq!(result.max, None);

        // Bloom filter should still be populated
        assert_eq!(bloom_hashes.len(), 100);
    }

    #[test]
    fn test_i64_bloom_filter_all_nulls() {
        // All null values - bloom filter should be empty
        let data: Vec<i64> = vec![i64::MIN; 100];
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 100);
        assert!(
            bloom_hashes.is_empty(),
            "Bloom filter should be empty for all nulls"
        );
    }

    #[test]
    fn test_i32_bloom_filter_rle_path() {
        let data: Vec<i32> = (0..100).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(bloom_hashes.len(), 100);

        for val in &data {
            assert!(bloom_hashes.contains(&hash_native(*val)));
        }
    }

    #[test]
    fn test_i32_bloom_filter_bitpacked_path() {
        let mut data: Vec<i32> = (0..100).collect();
        data[25] = i32::MIN;
        data[75] = i32::MIN;

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 2);
        assert_eq!(bloom_hashes.len(), 98);
        assert!(!bloom_hashes.contains(&hash_native(i32::MIN)));
    }

    #[test]
    fn test_i32_bloom_filter_with_column_top() {
        let data: Vec<i32> = (0..50).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i32_def_levels(&mut buffer, &data, 15, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(bloom_hashes.len(), 50);
    }

    #[test]
    fn test_f64_bloom_filter_rle_path() {
        let data: Vec<f64> = (0..100).map(|x| x as f64).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(bloom_hashes.len(), 100);

        for val in &data {
            assert!(bloom_hashes.contains(&hash_native(*val)));
        }
    }

    #[test]
    fn test_f64_bloom_filter_bitpacked_path() {
        let mut data: Vec<f64> = (0..100).map(|x| x as f64).collect();
        data[30] = f64::NAN;
        data[60] = f64::NAN;

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 2);
        assert_eq!(bloom_hashes.len(), 98);
    }

    #[test]
    fn test_f64_bloom_filter_all_nans() {
        let data: Vec<f64> = vec![f64::NAN; 100];
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 100);
        assert!(bloom_hashes.is_empty());
    }

    #[test]
    fn test_f32_bloom_filter_rle_path() {
        let data: Vec<f32> = (0..100).map(|x| x as f32).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(bloom_hashes.len(), 100);

        for val in &data {
            assert!(bloom_hashes.contains(&hash_native(*val)));
        }
    }

    #[test]
    fn test_f32_bloom_filter_bitpacked_path() {
        let mut data: Vec<f32> = (0..100).map(|x| x as f32).collect();
        data[40] = f32::NAN;
        data[80] = f32::NAN;

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 2);
        assert_eq!(bloom_hashes.len(), 98);
    }

    #[test]
    fn test_bloom_filter_large_data() {
        // Test bloom filter with large dataset (> EXACT_DEDUP_THRESHOLD) to verify SIMD + HLL paths
        let data: Vec<i64> = (0..10_000).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        let est = bloom_hashes.len();
        assert!(
            (9_000..=11_000).contains(&est),
            "HLL estimate for 10,000 distinct values should be close to 10,000, got {est}"
        );
        let bitset = bloom_hashes.finish(0.01).expect("non-empty bitset");
        for &val in &data {
            assert!(
                parquet2::bloom_filter::is_in_set(&bitset, hash_native(val)),
                "Bloom filter must have zero false negatives for value {val}"
            );
        }
    }

    #[test]
    fn test_bloom_filter_remainder_handling() {
        // Test with data size that doesn't align to SIMD chunk size
        // i64 uses 8-element chunks, so 67 elements = 8 chunks + 3 remainder
        let data: Vec<i64> = (0..67).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(bloom_hashes.len(), 67);

        // Verify all values including remainder
        for val in &data {
            assert!(
                bloom_hashes.contains(&hash_native(*val)),
                "Missing hash for value {}",
                val
            );
        }
    }

    #[test]
    fn test_bloom_filter_duplicate_values() {
        // Duplicate values should result in same hash
        let data: Vec<i64> = vec![1, 2, 3, 1, 2, 3, 1, 2, 3, 4];
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        // Only 4 unique values: 1, 2, 3, 4
        assert_eq!(bloom_hashes.len(), 4);
    }

    #[test]
    fn test_bloom_filter_negative_values() {
        let data: Vec<i64> = (-50..50).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(bloom_hashes.len(), 100);

        // Verify negative values are correctly hashed
        assert!(bloom_hashes.contains(&hash_native(-50i64)));
        assert!(bloom_hashes.contains(&hash_native(-1i64)));
        assert!(bloom_hashes.contains(&hash_native(0i64)));
        assert!(bloom_hashes.contains(&hash_native(49i64)));
    }

    #[test]
    fn test_i32_bloom_filter_remainder_handling() {
        // i32 uses 16-element chunks, so 35 elements = 2 chunks + 3 remainder
        let data: Vec<i32> = (0..35).collect();
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(bloom_hashes.len(), 35);
    }

    #[test]
    fn test_f64_bloom_filter_special_values() {
        // Test with special f64 values (infinity is valid, not null)
        let data = vec![
            f64::NEG_INFINITY,
            -1.0,
            0.0,
            1.0,
            f64::INFINITY,
            f64::NAN, // null
        ];
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        // 5 valid values (excluding NaN)
        assert_eq!(bloom_hashes.len(), 5);

        // Verify special values are in bloom filter
        assert!(bloom_hashes.contains(&hash_native(f64::NEG_INFINITY)));
        assert!(bloom_hashes.contains(&hash_native(f64::INFINITY)));
        assert!(bloom_hashes.contains(&hash_native(0.0f64)));
    }

    #[test]
    fn test_f32_bloom_filter_special_values() {
        let data = vec![
            f32::NEG_INFINITY,
            -1.0f32,
            0.0f32,
            1.0f32,
            f32::INFINITY,
            f32::NAN,
        ];
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(bloom_hashes.len(), 5);

        assert!(bloom_hashes.contains(&hash_native(f32::NEG_INFINITY)));
        assert!(bloom_hashes.contains(&hash_native(f32::INFINITY)));
    }

    #[test]
    fn test_f64_bloom_filter_signed_zero_canonicalization() {
        let neg_zero: f64 = -0.0;
        let pos_zero: f64 = 0.0;

        assert_ne!(neg_zero.to_bits(), pos_zero.to_bits());
        assert_eq!(neg_zero, pos_zero);

        let data = vec![-1.0f64, neg_zero, 1.0f64];
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(bloom_hashes.len(), 3);

        assert!(bloom_hashes.contains(&hash_f64(pos_zero)));
        assert!(bloom_hashes.contains(&hash_f64(neg_zero)));
        assert_eq!(hash_f64(neg_zero), hash_f64(pos_zero));
    }

    #[test]
    fn test_f32_bloom_filter_signed_zero_canonicalization() {
        let neg_zero: f32 = -0.0;
        let pos_zero: f32 = 0.0;

        assert_ne!(neg_zero.to_bits(), pos_zero.to_bits());
        assert_eq!(neg_zero, pos_zero);

        let data = vec![-1.0f32, neg_zero, 1.0f32];
        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 0);
        assert_eq!(bloom_hashes.len(), 3);

        assert!(bloom_hashes.contains(&hash_f32(pos_zero)));
        assert!(bloom_hashes.contains(&hash_f32(neg_zero)));
        assert_eq!(hash_f32(neg_zero), hash_f32(pos_zero));
    }

    #[test]
    fn test_f64_bloom_filter_rle_to_bitpacked_fallback_during_probe() {
        // Test fallback when NaN is detected during probe phase (within first PROBE_SIZE_64=128 elements).
        // This tests early exit before verify phase starts.
        let mut data: Vec<f64> = (0..100).map(|i| i as f64).collect();
        data.push(f64::NAN);
        data.extend((101..150).map(|i| i as f64));

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(bloom_hashes.len(), 149);

        for i in 0..100 {
            assert!(
                bloom_hashes.contains(&hash_f64(i as f64)),
                "missing value {} before fallback",
                i
            );
        }
        for i in 101..150 {
            assert!(
                bloom_hashes.contains(&hash_f64(i as f64)),
                "missing value {} after fallback",
                i
            );
        }
    }

    #[test]
    fn test_f64_bloom_filter_rle_to_bitpacked_fallback_mid_scan() {
        let mut data: Vec<f64> = (0..150).map(|i| i as f64).collect();
        data.push(f64::NAN); // NaN at index 150, after probe window (128)
        data.extend((151..200).map(|i| i as f64));

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(bloom_hashes.len(), 199);

        for i in 0..128 {
            assert!(
                bloom_hashes.contains(&hash_f64(i as f64)),
                "missing value {} from probe phase",
                i
            );
        }
        for i in 128..150 {
            assert!(
                bloom_hashes.contains(&hash_f64(i as f64)),
                "missing value {} from verify phase before fallback",
                i
            );
        }
        for i in 151..200 {
            assert!(
                bloom_hashes.contains(&hash_f64(i as f64)),
                "missing value {} after fallback",
                i
            );
        }
    }

    #[test]
    fn test_f32_bloom_filter_rle_to_bitpacked_fallback_during_probe() {
        let mut data: Vec<f32> = (0..100).map(|i| i as f32).collect();
        data.push(f32::NAN);
        data.extend((101..150).map(|i| i as f32));

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(bloom_hashes.len(), 149);

        for i in 0..100 {
            assert!(
                bloom_hashes.contains(&hash_f32(i as f32)),
                "missing value {} before fallback",
                i
            );
        }
        for i in 101..150 {
            assert!(
                bloom_hashes.contains(&hash_f32(i as f32)),
                "missing value {} after fallback",
                i
            );
        }
    }

    #[test]
    fn test_f32_bloom_filter_rle_to_bitpacked_fallback_mid_scan() {
        let mut data: Vec<f32> = (0..300).map(|i| i as f32).collect();
        data.push(f32::NAN); // NaN at index 300, after probe window (256)
        data.extend((301..400).map(|i| i as f32));

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_f32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(bloom_hashes.len(), 399);

        for i in 0..256 {
            assert!(
                bloom_hashes.contains(&hash_f32(i as f32)),
                "missing value {} from probe phase",
                i
            );
        }
        for i in 256..300 {
            assert!(
                bloom_hashes.contains(&hash_f32(i as f32)),
                "missing value {} from verify phase before fallback",
                i
            );
        }
        for i in 301..400 {
            assert!(
                bloom_hashes.contains(&hash_f32(i as f32)),
                "missing value {} after fallback",
                i
            );
        }
    }

    #[test]
    fn test_i64_bloom_filter_rle_to_bitpacked_fallback_during_probe() {
        let mut data: Vec<i64> = (0..100).collect();
        data.push(i64::MIN);
        data.extend(101..150);

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(bloom_hashes.len(), 149);

        for i in 0i64..100 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} before fallback",
                i
            );
        }
        for i in 101i64..150 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} after fallback",
                i
            );
        }
    }

    #[test]
    fn test_i64_bloom_filter_rle_to_bitpacked_fallback_mid_scan() {
        let mut data: Vec<i64> = (0..150).collect();
        data.push(i64::MIN);
        data.extend(151..200);

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i64_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(bloom_hashes.len(), 199);

        for i in 0i64..128 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} from probe phase",
                i
            );
        }
        for i in 128i64..150 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} from verify phase before fallback",
                i
            );
        }
        for i in 151i64..200 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} after fallback",
                i
            );
        }
    }

    #[test]
    fn test_i32_bloom_filter_rle_to_bitpacked_fallback_during_probe() {
        let mut data: Vec<i32> = (0..100).collect();
        data.push(i32::MIN);
        data.extend(101..150);

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(bloom_hashes.len(), 149);

        for i in 0i32..100 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} before fallback",
                i
            );
        }
        for i in 101i32..150 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} after fallback",
                i
            );
        }
    }

    #[test]
    fn test_i32_bloom_filter_rle_to_bitpacked_fallback_mid_scan() {
        let mut data: Vec<i32> = (0..300).collect();
        data.push(i32::MIN);
        data.extend(301..400);

        let mut buffer = Vec::new();
        let mut bloom_hashes = BloomFilterBuilder::new();

        let result =
            encode_i32_def_levels(&mut buffer, &data, 0, true, Some(&mut bloom_hashes)).unwrap();

        assert_eq!(result.null_count, 1);
        assert_eq!(bloom_hashes.len(), 399);

        for i in 0i32..256 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} from probe phase",
                i
            );
        }
        for i in 256i32..300 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} from verify phase before fallback",
                i
            );
        }
        for i in 301i32..400 {
            assert!(
                bloom_hashes.contains(&hash_native(i)),
                "missing value {} after fallback",
                i
            );
        }
    }

    // ==========================================================================
    // f64/f32 statistics, definition levels and bloom hashes against a reference
    // ==========================================================================

    /// Min and max of the values that are not NaN, by plain comparison; `None` when every
    /// value is NaN. A zero's sign is left to the comparison: the writer normalizes it later.
    fn reference_min_max<T: Copy + PartialOrd>(values: &[T]) -> Option<(T, T)> {
        #[allow(clippy::eq_op)] // NaN is the one value not equal to itself
        let present = |v: &T| v == v;
        values
            .iter()
            .copied()
            .filter(present)
            .fold(None, |acc, v| match acc {
                None => Some((v, v)),
                Some((lo, hi)) => Some((if v < lo { v } else { lo }, if v > hi { v } else { hi })),
            })
    }

    /// Encodes `values` behind `column_top` nulls, with statistics on and then off, and checks
    /// the null count, min, max, definition levels and bloom hashes against the reference.
    fn check_f64_page(values: &[f64], column_top: usize, with_bloom: bool, context: &str) {
        for compute_stats in [true, false] {
            check_f64_page_with(values, column_top, with_bloom, compute_stats, context);
        }
    }

    fn check_f64_page_with(
        values: &[f64],
        column_top: usize,
        with_bloom: bool,
        compute_stats: bool,
        context: &str,
    ) {
        let context = format!("{context}, stats {compute_stats}");
        let mut buffer = Vec::new();
        let mut bloom = BloomFilterBuilder::new();
        let result = encode_f64_def_levels(
            &mut buffer,
            values,
            column_top,
            compute_stats,
            with_bloom.then_some(&mut bloom),
        )
        .unwrap();

        let nulls = values.iter().filter(|v| v.is_nan()).count();
        assert_eq!(result.null_count, nulls, "{context}: null count");
        let expected = reference_min_max(values).filter(|_| compute_stats);
        assert_eq!(
            result.min.zip(result.max),
            expected,
            "{context}: min and max"
        );
        let present: Vec<bool> = std::iter::repeat_n(false, column_top)
            .chain(values.iter().map(|v| !v.is_nan()))
            .collect();
        assert_eq!(
            decode_def_levels(&buffer, present.len()),
            present,
            "{context}: definition levels"
        );
        if with_bloom {
            let expected: std::collections::HashSet<u64> = values
                .iter()
                .filter(|v| !v.is_nan())
                .map(|&v| hash_f64(v))
                .collect();
            assert_eq!(bloom.len(), expected.len(), "{context}: bloom count");
            for h in &expected {
                assert!(bloom.contains(h), "{context}: missing bloom hash {h}");
            }
        }
    }

    fn check_f32_page(values: &[f32], column_top: usize, with_bloom: bool, context: &str) {
        for compute_stats in [true, false] {
            check_f32_page_with(values, column_top, with_bloom, compute_stats, context);
        }
    }

    fn check_f32_page_with(
        values: &[f32],
        column_top: usize,
        with_bloom: bool,
        compute_stats: bool,
        context: &str,
    ) {
        let context = format!("{context}, stats {compute_stats}");
        let mut buffer = Vec::new();
        let mut bloom = BloomFilterBuilder::new();
        let result = encode_f32_def_levels(
            &mut buffer,
            values,
            column_top,
            compute_stats,
            with_bloom.then_some(&mut bloom),
        )
        .unwrap();

        let nulls = values.iter().filter(|v| v.is_nan()).count();
        assert_eq!(result.null_count, nulls, "{context}: null count");
        let expected = reference_min_max(values).filter(|_| compute_stats);
        assert_eq!(
            result.min.zip(result.max),
            expected,
            "{context}: min and max"
        );
        let present: Vec<bool> = std::iter::repeat_n(false, column_top)
            .chain(values.iter().map(|v| !v.is_nan()))
            .collect();
        assert_eq!(
            decode_def_levels(&buffer, present.len()),
            present,
            "{context}: definition levels"
        );
        if with_bloom {
            let expected: std::collections::HashSet<u64> = values
                .iter()
                .filter(|v| !v.is_nan())
                .map(|&v| hash_f32(v))
                .collect();
            assert_eq!(bloom.len(), expected.len(), "{context}: bloom count");
            for h in &expected {
                assert!(bloom.contains(h), "{context}: missing bloom hash {h}");
            }
        }
    }

    /// Pages of `len` values where the min and the max sit at each position of interest:
    /// first and last lane of a chunk, the probe boundary, the remainder. Each page comes
    /// without nulls (fast path, both the probe and the rest when it is long enough) and with
    /// every third other value null (bitpacked path).
    fn pages_by_position(lens: &[usize], lanes: usize, probe: usize) -> Vec<(Vec<f64>, String)> {
        let mut pages = Vec::new();
        for &len in lens {
            let mut positions = vec![
                0,
                len / 2,
                len - 1,
                lanes.min(len - 1),
                (lanes - 1).min(len - 1),
            ];
            if probe < len {
                positions.extend([probe - 1, probe]);
            }
            for &at in &positions {
                let other = (at + len / 3 + 1) % len;
                for with_nulls in [false, true] {
                    let page: Vec<f64> = (0..len)
                        .map(|i| match i {
                            _ if i == at => -1e9,
                            _ if i == other => 1e9,
                            _ if with_nulls && i % 3 == 1 => f64::NAN,
                            _ => (i % 97) as f64 - 48.0,
                        })
                        .collect();
                    pages.push((
                        page,
                        format!("len {len}, min at {at}, max at {other}, nulls {with_nulls}"),
                    ));
                }
            }
        }
        pages
    }

    #[test]
    fn test_f64_stats_by_position() {
        let lens = [1, 7, 8, 9, 16, 127, 128, 129, 136, 300];
        for (page, context) in pages_by_position(&lens, 8, PROBE_SIZE_64) {
            for column_top in [0, 5] {
                for with_bloom in [false, true] {
                    let context = format!("{context}, top {column_top}, bloom {with_bloom}");
                    check_f64_page(&page, column_top, with_bloom, &context);
                }
            }
        }
    }

    #[test]
    fn test_f32_stats_by_position() {
        let lens = [1, 15, 16, 17, 24, 25, 255, 256, 257, 270, 600];
        for (page, context) in pages_by_position(&lens, 16, PROBE_SIZE_32) {
            let page: Vec<f32> = page.iter().map(|&v| v as f32).collect();
            for column_top in [0, 5] {
                for with_bloom in [false, true] {
                    let context = format!("{context}, top {column_top}, bloom {with_bloom}");
                    check_f32_page(&page, column_top, with_bloom, &context);
                }
            }
        }
    }

    /// NaN bit patterns a column can hold as null: quiet, negative, signaling, with payload.
    const F64_NULLS: [u64; 4] = [
        0x7FF8_0000_0000_0000,
        0xFFF8_0000_0000_0000,
        0x7FF0_0000_0000_0001,
        0xFFF8_0000_0000_0042,
    ];
    const F32_NULLS: [u32; 4] = [0x7FC0_0000, 0xFFC0_0000, 0x7F80_0001, 0xFFC0_0042];

    const F64_SPECIAL: [f64; 12] = [
        f64::NEG_INFINITY,
        f64::MIN,
        -1.5,
        -f64::MIN_POSITIVE,
        -f64::from_bits(1),
        -0.0,
        0.0,
        f64::from_bits(1),
        f64::MIN_POSITIVE,
        2.5,
        f64::MAX,
        f64::INFINITY,
    ];
    const F32_SPECIAL: [f32; 12] = [
        f32::NEG_INFINITY,
        f32::MIN,
        -1.5,
        -f32::MIN_POSITIVE,
        -f32::from_bits(1),
        -0.0,
        0.0,
        f32::from_bits(1),
        f32::MIN_POSITIVE,
        2.5,
        f32::MAX,
        f32::INFINITY,
    ];

    /// A page of up to 600 values: null density from none to all, a quarter of the values
    /// special (infinities, extremes, subnormals, both zeros), the rest random.
    fn random_page_shape(rng: &mut StdRng) -> (usize, u32, usize, bool) {
        let len = rng.random_range(0..=600);
        let null_percent = [0, 0, 5, 50, 95, 100][rng.random_range(0..6)];
        let column_top = [0, 0, 0, 1, 7, 8, 9][rng.random_range(0..7)];
        (len, null_percent, column_top, rng.random_range(0..2) == 0)
    }

    #[test]
    fn test_f64_stats_random_pages() {
        for seed in 0..2_000u64 {
            let mut rng = StdRng::seed_from_u64(seed);
            let (len, null_percent, column_top, with_bloom) = random_page_shape(&mut rng);
            let page: Vec<f64> = (0..len)
                .map(|_| {
                    if rng.random_range(0..100) < null_percent {
                        f64::from_bits(F64_NULLS[rng.random_range(0..F64_NULLS.len())])
                    } else if rng.random_range(0..4) == 0 {
                        F64_SPECIAL[rng.random_range(0..F64_SPECIAL.len())]
                    } else {
                        rng.random_range(-1e6..1e6)
                    }
                })
                .collect();
            check_f64_page(&page, column_top, with_bloom, &format!("seed {seed}"));
        }
    }

    #[test]
    fn test_f32_stats_random_pages() {
        for seed in 0..2_000u64 {
            let mut rng = StdRng::seed_from_u64(seed);
            let (len, null_percent, column_top, with_bloom) = random_page_shape(&mut rng);
            let page: Vec<f32> = (0..len)
                .map(|_| {
                    if rng.random_range(0..100) < null_percent {
                        f32::from_bits(F32_NULLS[rng.random_range(0..F32_NULLS.len())])
                    } else if rng.random_range(0..4) == 0 {
                        F32_SPECIAL[rng.random_range(0..F32_SPECIAL.len())]
                    } else {
                        rng.random_range(-1e6..1e6)
                    }
                })
                .collect();
            check_f32_page(&page, column_top, with_bloom, &format!("seed {seed}"));
        }
    }

    #[test]
    fn test_def_levels_and_stats_match_oracle_across_tiers() {
        use crate::kernel::simd::Isa;
        use parquet2::bloom_filter::hash_native;

        let mut rng = StdRng::seed_from_u64(0x51D0_7E57);
        let column_tops = [0usize, 1, 7, 8, 13, 300, 4_200];

        // Build representative pages covering empty, small, RLE probe boundary (128),
        // late nulls, mixed, all-null, all-present, and 4 KiB bitpack buffer flush (>32_768 rows).
        let i64_pages: Vec<Vec<i64>> = vec![
            vec![],
            vec![i64::MIN],
            vec![i64::MIN + 1, 0, i64::MAX],
            vec![i64::MIN; 300],
            (0..300).map(|i| i * 7 - 500).collect(),
            {
                let mut v: Vec<i64> = (0..300).map(|i| i - 150).collect();
                v[250] = i64::MIN;
                v
            },
            (0..35_000)
                .map(|i| {
                    if i % 13 == 0 {
                        i64::MIN
                    } else if i == 1 {
                        i64::MIN + 1
                    } else if i == 2 {
                        i64::MAX
                    } else {
                        rng.random()
                    }
                })
                .collect(),
        ];
        let i32_pages: Vec<Vec<i32>> = vec![
            vec![],
            vec![i32::MIN],
            vec![i32::MIN + 1, 0, i32::MAX],
            vec![i32::MIN; 300],
            (0..300).map(|i| i * 3 - 200).collect(),
            {
                let mut v: Vec<i32> = (0..300).map(|i| i - 100).collect();
                v[240] = i32::MIN;
                v
            },
            (0..35_000)
                .map(|i| {
                    if i % 11 == 0 {
                        i32::MIN
                    } else if i == 1 {
                        i32::MIN + 1
                    } else if i == 2 {
                        i32::MAX
                    } else {
                        rng.random()
                    }
                })
                .collect(),
        ];

        let f64_pages: Vec<Vec<f64>> = vec![
            vec![],
            vec![f64::from_bits(F64_NULLS[0])],
            vec![-0.0],
            vec![f64::from_bits(F64_NULLS[1]); 300],
            (0..300)
                .map(|i| F64_SPECIAL[i % F64_SPECIAL.len()])
                .collect(),
            {
                let mut v: Vec<f64> = (0..300).map(|i| (i as f64) * 0.5 - 50.0).collect();
                v[250] = f64::from_bits(F64_NULLS[2]);
                v
            },
            (0..35_000)
                .map(|i| {
                    if i % 9 == 0 {
                        f64::from_bits(F64_NULLS[i % F64_NULLS.len()])
                    } else if i < 24 {
                        F64_SPECIAL[i % F64_SPECIAL.len()]
                    } else {
                        (i as f64) * 0.25 - 1_000.0
                    }
                })
                .collect(),
        ];
        let f32_pages: Vec<Vec<f32>> = vec![
            vec![],
            vec![f32::from_bits(F32_NULLS[0])],
            vec![-0.0f32],
            vec![f32::from_bits(F32_NULLS[1]); 320],
            (0..320)
                .map(|i| F32_SPECIAL[i % F32_SPECIAL.len()])
                .collect(),
            {
                let mut v: Vec<f32> = (0..320).map(|i| (i as f32) * 0.5 - 50.0).collect();
                v[280] = f32::from_bits(F32_NULLS[2]);
                v
            },
            (0..35_000)
                .map(|i| {
                    if i % 7 == 0 {
                        f32::from_bits(F32_NULLS[i % F32_NULLS.len()])
                    } else if i < 24 {
                        F32_SPECIAL[i % F32_SPECIAL.len()]
                    } else {
                        (i as f32) * 0.5 - 500.0
                    }
                })
                .collect(),
        ];

        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for &column_top in &column_tops {
                for compute_stats in [false, true] {
                    for (pi, page) in i64_pages.iter().enumerate() {
                        if page.len() > 1000 && column_top > 13 {
                            continue;
                        }
                        let with_bloom = compute_stats && pi % 2 == 1;
                        let mut buf = Vec::new();
                        let mut hashes = BloomFilterBuilder::new();
                        let res = encode_i64_def_levels_with_tier(
                            tier,
                            &mut buf,
                            page,
                            column_top,
                            compute_stats,
                            with_bloom.then_some(&mut hashes),
                        )
                        .unwrap();
                        let exp_nulls = page.iter().filter(|&&v| v == i64::MIN).count();
                        let exp_min = compute_stats
                            .then(|| page.iter().copied().filter(|&v| v != i64::MIN).min())
                            .flatten();
                        let exp_max = compute_stats
                            .then(|| page.iter().copied().filter(|&v| v != i64::MIN).max())
                            .flatten();
                        assert_eq!(res.null_count, exp_nulls, "i64 isa={} pi={pi}", isa.name());
                        assert_eq!(res.min, exp_min, "i64 isa={} pi={pi}", isa.name());
                        assert_eq!(res.max, exp_max, "i64 isa={} pi={pi}", isa.name());
                        let decoded = decode_def_levels(&buf, column_top + page.len());
                        assert_eq!(decoded.len(), column_top + page.len());
                        assert!(decoded[..column_top].iter().all(|&p| !p));
                        for (i, &v) in page.iter().enumerate() {
                            assert_eq!(decoded[column_top + i], v != i64::MIN);
                        }
                        if with_bloom {
                            let exp_hashes: std::collections::HashSet<u64> = page
                                .iter()
                                .copied()
                                .filter(|&v| v != i64::MIN)
                                .map(hash_native)
                                .collect();
                            assert_eq!(hashes.len(), exp_hashes.len());
                            for h in &exp_hashes {
                                assert!(hashes.contains(h));
                            }
                        }
                    }
                    for (pi, page) in i32_pages.iter().enumerate() {
                        if page.len() > 1000 && column_top > 13 {
                            continue;
                        }
                        let with_bloom = compute_stats && pi % 2 == 1;
                        let mut buf = Vec::new();
                        let mut hashes = BloomFilterBuilder::new();
                        let res = encode_i32_def_levels_with_tier(
                            tier,
                            &mut buf,
                            page,
                            column_top,
                            compute_stats,
                            with_bloom.then_some(&mut hashes),
                        )
                        .unwrap();
                        let exp_nulls = page.iter().filter(|&&v| v == i32::MIN).count();
                        let exp_min = compute_stats
                            .then(|| page.iter().copied().filter(|&v| v != i32::MIN).min())
                            .flatten();
                        let exp_max = compute_stats
                            .then(|| page.iter().copied().filter(|&v| v != i32::MIN).max())
                            .flatten();
                        assert_eq!(res.null_count, exp_nulls, "i32 isa={} pi={pi}", isa.name());
                        assert_eq!(res.min, exp_min, "i32 isa={} pi={pi}", isa.name());
                        assert_eq!(res.max, exp_max, "i32 isa={} pi={pi}", isa.name());
                        let decoded = decode_def_levels(&buf, column_top + page.len());
                        assert_eq!(decoded.len(), column_top + page.len());
                        assert!(decoded[..column_top].iter().all(|&p| !p));
                        for (i, &v) in page.iter().enumerate() {
                            assert_eq!(decoded[column_top + i], v != i32::MIN);
                        }
                        if with_bloom {
                            let exp_hashes: std::collections::HashSet<u64> = page
                                .iter()
                                .copied()
                                .filter(|&v| v != i32::MIN)
                                .map(hash_native)
                                .collect();
                            assert_eq!(hashes.len(), exp_hashes.len());
                            for h in &exp_hashes {
                                assert!(hashes.contains(h));
                            }
                        }
                    }
                    for (pi, page) in f64_pages.iter().enumerate() {
                        if page.len() > 1000 && column_top > 13 {
                            continue;
                        }
                        let with_bloom = compute_stats && pi % 2 == 1;
                        let mut buf = Vec::new();
                        let mut hashes = BloomFilterBuilder::new();
                        let res = encode_f64_def_levels_with_tier(
                            tier,
                            &mut buf,
                            page,
                            column_top,
                            compute_stats,
                            with_bloom.then_some(&mut hashes),
                        )
                        .unwrap();
                        let exp_nulls = page.iter().filter(|v| v.is_nan()).count();
                        let exp_min = compute_stats
                            .then(|| {
                                page.iter()
                                    .copied()
                                    .filter(|v| !v.is_nan())
                                    .reduce(f64::min)
                            })
                            .flatten();
                        let exp_max = compute_stats
                            .then(|| {
                                page.iter()
                                    .copied()
                                    .filter(|v| !v.is_nan())
                                    .reduce(f64::max)
                            })
                            .flatten();
                        assert_eq!(res.null_count, exp_nulls, "f64 isa={} pi={pi}", isa.name());
                        assert_eq!(
                            res.min.map(|v| if v == 0.0 {
                                0.0f64.to_bits()
                            } else {
                                v.to_bits()
                            }),
                            exp_min.map(|v| if v == 0.0 {
                                0.0f64.to_bits()
                            } else {
                                v.to_bits()
                            }),
                            "f64 min isa={} pi={pi} stats={compute_stats}",
                            isa.name()
                        );
                        assert_eq!(
                            res.max.map(|v| if v == 0.0 {
                                0.0f64.to_bits()
                            } else {
                                v.to_bits()
                            }),
                            exp_max.map(|v| if v == 0.0 {
                                0.0f64.to_bits()
                            } else {
                                v.to_bits()
                            }),
                            "f64 max isa={} pi={pi} stats={compute_stats}",
                            isa.name()
                        );
                        let decoded = decode_def_levels(&buf, column_top + page.len());
                        assert_eq!(decoded.len(), column_top + page.len());
                        assert!(decoded[..column_top].iter().all(|&p| !p));
                        for (i, &v) in page.iter().enumerate() {
                            assert_eq!(decoded[column_top + i], !v.is_nan());
                        }
                        if with_bloom {
                            let exp_hashes: std::collections::HashSet<u64> = page
                                .iter()
                                .copied()
                                .filter(|v| !v.is_nan())
                                .map(hash_f64)
                                .collect();
                            assert_eq!(hashes.len(), exp_hashes.len());
                            for h in &exp_hashes {
                                assert!(hashes.contains(h));
                            }
                        }
                    }
                    for (pi, page) in f32_pages.iter().enumerate() {
                        if page.len() > 1000 && column_top > 13 {
                            continue;
                        }
                        let with_bloom = compute_stats && pi % 2 == 1;
                        let mut buf = Vec::new();
                        let mut hashes = BloomFilterBuilder::new();
                        let res = encode_f32_def_levels_with_tier(
                            tier,
                            &mut buf,
                            page,
                            column_top,
                            compute_stats,
                            with_bloom.then_some(&mut hashes),
                        )
                        .unwrap();
                        let exp_nulls = page.iter().filter(|v| v.is_nan()).count();
                        let exp_min = compute_stats
                            .then(|| {
                                page.iter()
                                    .copied()
                                    .filter(|v| !v.is_nan())
                                    .reduce(f32::min)
                            })
                            .flatten();
                        let exp_max = compute_stats
                            .then(|| {
                                page.iter()
                                    .copied()
                                    .filter(|v| !v.is_nan())
                                    .reduce(f32::max)
                            })
                            .flatten();
                        assert_eq!(res.null_count, exp_nulls, "f32 isa={} pi={pi}", isa.name());
                        assert_eq!(
                            res.min.map(|v| if v == 0.0 {
                                0.0f32.to_bits()
                            } else {
                                v.to_bits()
                            }),
                            exp_min.map(|v| if v == 0.0 {
                                0.0f32.to_bits()
                            } else {
                                v.to_bits()
                            }),
                            "f32 min isa={} pi={pi} stats={compute_stats}",
                            isa.name()
                        );
                        assert_eq!(
                            res.max.map(|v| if v == 0.0 {
                                0.0f32.to_bits()
                            } else {
                                v.to_bits()
                            }),
                            exp_max.map(|v| if v == 0.0 {
                                0.0f32.to_bits()
                            } else {
                                v.to_bits()
                            }),
                            "f32 max isa={} pi={pi} stats={compute_stats}",
                            isa.name()
                        );
                        let decoded = decode_def_levels(&buf, column_top + page.len());
                        assert_eq!(decoded.len(), column_top + page.len());
                        assert!(decoded[..column_top].iter().all(|&p| !p));
                        for (i, &v) in page.iter().enumerate() {
                            assert_eq!(decoded[column_top + i], !v.is_nan());
                        }
                        if with_bloom {
                            let exp_hashes: std::collections::HashSet<u64> = page
                                .iter()
                                .copied()
                                .filter(|v| !v.is_nan())
                                .map(hash_f32)
                                .collect();
                            assert_eq!(hashes.len(), exp_hashes.len());
                            for h in &exp_hashes {
                                assert!(hashes.contains(h));
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_pack_non_null_matches_scalar_across_tiers() {
        use crate::kernel::simd::Isa;

        let mut rng = StdRng::seed_from_u64(0x0BAC_1234);
        let lengths = [
            0usize, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 127, 128, 129, 257, 300,
        ];
        let prefixes = [0usize, 1, 3, 7];

        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for &len in &lengths {
                for pattern in 0..5u8 {
                    let i64_vals: Vec<i64> = (0..len)
                        .map(|i| match pattern {
                            0 => i64::MIN,
                            1 => i as i64 - 50,
                            2 => {
                                if i % 2 == 0 {
                                    i64::MIN
                                } else {
                                    i as i64
                                }
                            }
                            3 => {
                                if i == len / 2 {
                                    i64::MIN + 1
                                } else {
                                    i64::MIN
                                }
                            }
                            _ => {
                                if rng.random_range(0..4) == 0 {
                                    i64::MIN
                                } else {
                                    rng.random()
                                }
                            }
                        })
                        .collect();
                    let i32_vals: Vec<i32> = (0..len)
                        .map(|i| match pattern {
                            0 => i32::MIN,
                            1 => i as i32 - 50,
                            2 => {
                                if i % 2 == 1 {
                                    i32::MIN
                                } else {
                                    i as i32
                                }
                            }
                            3 => {
                                if i == len / 2 {
                                    i32::MAX
                                } else {
                                    i32::MIN
                                }
                            }
                            _ => {
                                if rng.random_range(0..4) == 0 {
                                    i32::MIN
                                } else {
                                    rng.random()
                                }
                            }
                        })
                        .collect();
                    let f64_vals: Vec<f64> = (0..len)
                        .map(|i| match pattern {
                            0 => f64::from_bits(F64_NULLS[i % F64_NULLS.len()]),
                            1 => F64_SPECIAL[i % F64_SPECIAL.len()],
                            2 => {
                                if i % 2 == 0 {
                                    f64::from_bits(F64_NULLS[i % F64_NULLS.len()])
                                } else {
                                    F64_SPECIAL[i % F64_SPECIAL.len()]
                                }
                            }
                            3 => {
                                if i == len / 2 {
                                    f64::NEG_INFINITY
                                } else {
                                    f64::from_bits(F64_NULLS[0])
                                }
                            }
                            _ => {
                                if rng.random_range(0..3) == 0 {
                                    f64::from_bits(F64_NULLS[rng.random_range(0..F64_NULLS.len())])
                                } else if rng.random_range(0..3) == 0 {
                                    F64_SPECIAL[rng.random_range(0..F64_SPECIAL.len())]
                                } else {
                                    rng.random_range(-1e6..1e6)
                                }
                            }
                        })
                        .collect();
                    let f32_vals: Vec<f32> = (0..len)
                        .map(|i| match pattern {
                            0 => f32::from_bits(F32_NULLS[i % F32_NULLS.len()]),
                            1 => F32_SPECIAL[i % F32_SPECIAL.len()],
                            2 => {
                                if i % 2 == 1 {
                                    f32::from_bits(F32_NULLS[i % F32_NULLS.len()])
                                } else {
                                    F32_SPECIAL[i % F32_SPECIAL.len()]
                                }
                            }
                            3 => {
                                if i == len / 2 {
                                    -0.0f32
                                } else {
                                    f32::from_bits(F32_NULLS[0])
                                }
                            }
                            _ => {
                                if rng.random_range(0..3) == 0 {
                                    f32::from_bits(F32_NULLS[rng.random_range(0..F32_NULLS.len())])
                                } else if rng.random_range(0..3) == 0 {
                                    F32_SPECIAL[rng.random_range(0..F32_SPECIAL.len())]
                                } else {
                                    rng.random_range(-1e6..1e6)
                                }
                            }
                        })
                        .collect();

                    for &prefix_len in &prefixes {
                        // Test exact capacity AND deliberately under-estimated capacity (0)
                        // to exercise the growth-and-resume path.
                        for &under_estimate in &[false, true] {
                            let prefix = vec![0x5Au8; prefix_len];

                            let exp_i64: Vec<u8> = prefix
                                .iter()
                                .copied()
                                .chain(
                                    i64_vals
                                        .iter()
                                        .filter(|&&v| v != i64::MIN)
                                        .flat_map(|v| v.to_le_bytes()),
                                )
                                .collect();
                            let expected_n = if under_estimate {
                                0
                            } else {
                                (exp_i64.len() - prefix_len) / 8
                            };
                            let mut out = prefix.clone();
                            pack_non_null_i64_with_tier(tier, &i64_vals, expected_n, &mut out);
                            assert_eq!(out, exp_i64, "i64 isa={} len={len}", isa.name());

                            let exp_i32: Vec<u8> = prefix
                                .iter()
                                .copied()
                                .chain(
                                    i32_vals
                                        .iter()
                                        .filter(|&&v| v != i32::MIN)
                                        .flat_map(|v| v.to_le_bytes()),
                                )
                                .collect();
                            let expected_n = if under_estimate {
                                0
                            } else {
                                (exp_i32.len() - prefix_len) / 4
                            };
                            let mut out = prefix.clone();
                            pack_non_null_i32_with_tier(tier, &i32_vals, expected_n, &mut out);
                            assert_eq!(out, exp_i32, "i32 isa={} len={len}", isa.name());

                            let exp_f64: Vec<u8> = prefix
                                .iter()
                                .copied()
                                .chain(
                                    f64_vals
                                        .iter()
                                        .filter(|&&v| !v.is_nan())
                                        .flat_map(|v| v.to_le_bytes()),
                                )
                                .collect();
                            let expected_n = if under_estimate {
                                0
                            } else {
                                (exp_f64.len() - prefix_len) / 8
                            };
                            let mut out = prefix.clone();
                            pack_non_null_f64_with_tier(tier, &f64_vals, expected_n, &mut out);
                            assert_eq!(out, exp_f64, "f64 isa={} len={len}", isa.name());

                            let exp_f32: Vec<u8> = prefix
                                .iter()
                                .copied()
                                .chain(
                                    f32_vals
                                        .iter()
                                        .filter(|&&v| !v.is_nan())
                                        .flat_map(|v| v.to_le_bytes()),
                                )
                                .collect();
                            let expected_n = if under_estimate {
                                0
                            } else {
                                (exp_f32.len() - prefix_len) / 4
                            };
                            let mut out = prefix.clone();
                            pack_non_null_f32_with_tier(tier, &f32_vals, expected_n, &mut out);
                            assert_eq!(out, exp_f32, "f32 isa={} len={len}", isa.name());
                        }
                    }
                }
            }
        }
    }
}
