//! Decoders for Parquet `DELTA_LENGTH_BYTE_ARRAY` encoded data.
//!
//! [`DeltaLengthValues`] reads the values of a page from the packs of their lengths, see
//! [`DeltaPacks`]. [`DeltaLAVarcharSliceDecoder`] writes the VarcharSlice aux entries, the length and
//! the address of each value, straight from them, without a slicer and a column sink between them.

use crate::kernel::simd::{Isa, Tier};
use crate::parquet::error::{fmt_err, ParquetError, ParquetResult};
use crate::parquet_read::column_sink::Pushable;
use crate::parquet_read::decode::make_room;
use crate::parquet_read::decoders::delta_binary_packed::{
    decode_i32_chunk, DeltaPacks, MiniblockIterator, PACK,
};
use crate::parquet_read::page::ValuePosition;
use crate::parquet_read::ColumnChunkBuffers;
use crate::parquet_write::varchar::SLICE_NULL_HEADER;
use std::mem::MaybeUninit;

const AUX_ENTRY_SIZE: usize = 16;
const MAX_VARCHAR_LENGTH: u32 = (1 << 28) - 1; // 28 bits for length in header
/// Number of 32-element length packs decoded per L1-resident SIMD batch (256 u32 = 1 KiB).
const BATCH_PACKS: usize = 8;

/// Emits 16-byte `VarcharSlice` aux entries `[header, ptr]` for `lengths` (whose length is a
/// multiple of `PACK = 32`), returning `(sum_of_lengths, bitwise_or_of_lengths)`.
///
/// # Safety
/// `entries` must be writable for `lengths.len()` `[u64; 2]` items.
#[inline]
unsafe fn emit_varchar_slice_entries(
    tier: Tier,
    lengths: &[u32],
    base_ptr: *const u8,
    ascii: bool,
    entries: *mut [u64; 2],
) -> (u64, u32) {
    debug_assert!(lengths.len().is_multiple_of(PACK));
    match tier.isa() {
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512 => unsafe { simd_la_avx512::emit_entries(lengths, base_ptr, ascii, entries) },
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2 => unsafe { simd_la_avx2::emit_entries(lengths, base_ptr, ascii, entries) },
        #[cfg(target_arch = "aarch64")]
        Isa::Neon => unsafe { simd_la_neon::emit_entries(lengths, base_ptr, ascii, entries) },
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2 => unsafe { simd_la_scalar::emit_entries(lengths, base_ptr, ascii, entries) },
        #[cfg(test)]
        Isa::Scalar => unsafe { simd_la_scalar::emit_entries(lengths, base_ptr, ascii, entries) },
    }
}

/// Emits 16-byte aux-only `VarcharSlice` entries `[header, 0]` for `lengths` (multiple of `PACK`),
/// skipping pointer prefix sums and UTF-8 byte touches while returning `(sum_of_lengths, bitwise_or_of_lengths)`
/// for page-boundary and `MAX_VARCHAR_LENGTH` validation.
///
/// # Safety
/// `entries` must be writable for `lengths.len()` `[u64; 2]` items.
#[inline]
unsafe fn emit_varchar_slice_aux_only_entries(
    tier: Tier,
    lengths: &[u32],
    ascii: bool,
    entries: *mut [u64; 2],
) -> (u64, u32) {
    debug_assert!(lengths.len().is_multiple_of(PACK));
    match tier.isa() {
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512 => unsafe { simd_la_avx512::emit_aux_only_entries(lengths, ascii, entries) },
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2 => unsafe { simd_la_avx2::emit_aux_only_entries(lengths, ascii, entries) },
        #[cfg(target_arch = "aarch64")]
        Isa::Neon => unsafe { simd_la_neon::emit_aux_only_entries(lengths, ascii, entries) },
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2 => unsafe { simd_la_scalar::emit_aux_only_entries(lengths, ascii, entries) },
        #[cfg(test)]
        Isa::Scalar => unsafe { simd_la_scalar::emit_aux_only_entries(lengths, ascii, entries) },
    }
}

/// Fills `count` 16-byte `VarcharSlice` aux entries `[header, 0]` using SIMD vector stores.
///
/// # Safety
/// `entries` must be writable for `count` `[u64; 2]` items.
#[inline]
unsafe fn fill_const_entries(tier: Tier, entries: *mut [u64; 2], header: u64, count: usize) {
    match tier.isa() {
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512 => unsafe { simd_la_avx512::fill_const_entries(entries, header, count) },
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2 => unsafe { simd_la_avx2::fill_const_entries(entries, header, count) },
        #[cfg(target_arch = "aarch64")]
        Isa::Neon => unsafe { simd_la_neon::fill_const_entries(entries, header, count) },
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2 => unsafe { simd_la_scalar::fill_const_entries(entries, header, count) },
        #[cfg(test)]
        Isa::Scalar => unsafe { simd_la_scalar::fill_const_entries(entries, header, count) },
    }
}

/// Fills `count` 16-byte `VarcharSlice` NULL entries `[SLICE_NULL_HEADER, 0]` using SIMD vector stores.
///
/// # Safety
/// `entries` must be writable for `count` `[u64; 2]` items.
#[inline]
unsafe fn fill_null_entries(tier: Tier, entries: *mut [u64; 2], count: usize) {
    unsafe { fill_const_entries(tier, entries, SLICE_NULL_HEADER as u64, count) }
}

/// Computes `(sum_of_lengths_u64, bitwise_or_of_lengths)` for `lengths` (multiple of `PACK`).
#[inline]
fn sum_and_or_lengths(tier: Tier, lengths: &[u32]) -> (u64, u32) {
    debug_assert!(lengths.len().is_multiple_of(PACK));
    match tier.isa() {
        #[cfg(target_arch = "x86_64")]
        Isa::Avx512 => unsafe { simd_la_avx512::sum_and_or(lengths) },
        #[cfg(target_arch = "x86_64")]
        Isa::Avx2 => unsafe { simd_la_avx2::sum_and_or(lengths) },
        #[cfg(target_arch = "aarch64")]
        Isa::Neon => simd_la_neon::sum_and_or(lengths),
        #[cfg(target_arch = "x86_64")]
        Isa::Sse2 => simd_la_scalar::sum_and_or(lengths),
        #[cfg(test)]
        Isa::Scalar => simd_la_scalar::sum_and_or(lengths),
    }
}

#[cfg(any(test, target_arch = "x86_64"))]
mod simd_la_scalar {
    #[inline]
    pub(super) unsafe fn emit_entries(
        lengths: &[u32],
        base_ptr: *const u8,
        ascii: bool,
        entries: *mut [u64; 2],
    ) -> (u64, u32) {
        let mut off = 0u64;
        let mut bits = 0u32;
        let base = base_ptr as u64;
        for (i, &len) in lengths.iter().enumerate() {
            let header = (len << 4) | if ascii || len == 0 { 3 } else { 1 };
            let ptr = base.wrapping_add(off);
            unsafe { entries.add(i).write_unaligned([header as u64, ptr]) };
            off = off.wrapping_add(len as u64);
            bits |= len;
        }
        (off, bits)
    }

    #[inline]
    pub(super) unsafe fn emit_aux_only_entries(
        lengths: &[u32],
        ascii: bool,
        entries: *mut [u64; 2],
    ) -> (u64, u32) {
        let mut sum = 0u64;
        let mut bits = 0u32;
        for (i, &len) in lengths.iter().enumerate() {
            let header = (len << 4) | if ascii || len == 0 { 3 } else { 1 };
            unsafe { entries.add(i).write_unaligned([header as u64, 0]) };
            sum = sum.wrapping_add(len as u64);
            bits |= len;
        }
        (sum, bits)
    }

    #[inline]
    pub(super) unsafe fn fill_const_entries(entries: *mut [u64; 2], header: u64, count: usize) {
        let entry = [header, 0u64];
        for i in 0..count {
            unsafe { entries.add(i).write_unaligned(entry) };
        }
    }

    #[inline]
    pub(super) fn sum_and_or(lengths: &[u32]) -> (u64, u32) {
        let mut sum = 0u64;
        let mut bits = 0u32;
        for &len in lengths {
            sum += len as u64;
            bits |= len;
        }
        (sum, bits)
    }
}

#[cfg(target_arch = "aarch64")]
mod simd_la_neon {
    use std::arch::aarch64::*;

    #[inline]
    pub(super) unsafe fn emit_entries(
        lengths: &[u32],
        base_ptr: *const u8,
        ascii: bool,
        entries: *mut [u64; 2],
    ) -> (u64, u32) {
        unsafe {
            let zero64 = vdupq_n_u64(0);
            let v_base = vdupq_n_u64(base_ptr as u64);
            let v_one = vdupq_n_u32(1);
            let v_two = vdupq_n_u32(2);
            let v_three = vdupq_n_u32(3);
            let mut carry = vdupq_n_u64(0);
            let mut bits_or = vdupq_n_u32(0);
            let mut src = lengths.as_ptr();
            let mut dst = entries.cast::<u64>();
            let n = lengths.len();
            let mut i = 0;
            while i < n {
                let len4 = vld1q_u32(src);
                bits_or = vorrq_u32(bits_or, len4);
                let flags = if ascii {
                    v_three
                } else {
                    vorrq_u32(v_one, vandq_u32(vceqzq_u32(len4), v_two))
                };
                let hdr4 = vorrq_u32(vshlq_n_u32::<4>(len4), flags);
                let hdr0 = vmovl_u32(vget_low_u32(hdr4));
                let hdr1 = vmovl_high_u32(hdr4);

                let l0 = vmovl_u32(vget_low_u32(len4));
                let l1 = vmovl_high_u32(len4);
                let sh0 = vextq_u64::<1>(zero64, l0);
                let sh1 = vextq_u64::<1>(zero64, l1);
                let sum0 = vaddq_u64(l0, sh0);
                let sum1 = vaddq_u64(l1, sh1);
                let s0 = vdupq_laneq_u64::<1>(sum0);
                let s1 = vdupq_laneq_u64::<1>(sum1);
                let c = carry;
                let off0 = vaddq_u64(c, sh0);
                let off1 = vaddq_u64(vaddq_u64(c, s0), sh1);
                let ptr0 = vaddq_u64(v_base, off0);
                let ptr1 = vaddq_u64(v_base, off1);
                carry = vaddq_u64(c, vaddq_u64(s0, s1));

                vst2q_u64(dst, uint64x2x2_t(hdr0, ptr0));
                vst2q_u64(dst.add(4), uint64x2x2_t(hdr1, ptr1));
                src = src.add(4);
                dst = dst.add(8);
                i += 4;
            }
            let total = vgetq_lane_u64::<0>(carry);
            let p = vorr_u32(vget_low_u32(bits_or), vget_high_u32(bits_or));
            let bits = vget_lane_u32::<0>(p) | vget_lane_u32::<1>(p);
            (total, bits)
        }
    }

    #[inline]
    pub(super) unsafe fn emit_aux_only_entries(
        lengths: &[u32],
        ascii: bool,
        entries: *mut [u64; 2],
    ) -> (u64, u32) {
        unsafe {
            let zero64 = vdupq_n_u64(0);
            let v_one = vdupq_n_u32(1);
            let v_two = vdupq_n_u32(2);
            let v_three = vdupq_n_u32(3);
            let mut sum0 = vdupq_n_u64(0);
            let mut bits_or = vdupq_n_u32(0);
            let mut src = lengths.as_ptr();
            let mut dst = entries.cast::<u64>();
            let n = lengths.len();
            let mut i = 0;
            while i < n {
                let len4 = vld1q_u32(src);
                bits_or = vorrq_u32(bits_or, len4);
                sum0 = vpadalq_u32(sum0, len4);
                let flags = if ascii {
                    v_three
                } else {
                    vorrq_u32(v_one, vandq_u32(vceqzq_u32(len4), v_two))
                };
                let hdr4 = vorrq_u32(vshlq_n_u32::<4>(len4), flags);
                let hdr0 = vmovl_u32(vget_low_u32(hdr4));
                let hdr1 = vmovl_high_u32(hdr4);
                vst2q_u64(dst, uint64x2x2_t(hdr0, zero64));
                vst2q_u64(dst.add(4), uint64x2x2_t(hdr1, zero64));
                src = src.add(4);
                dst = dst.add(8);
                i += 4;
            }
            let total = vaddvq_u64(sum0);
            let p = vorr_u32(vget_low_u32(bits_or), vget_high_u32(bits_or));
            let bits = vget_lane_u32::<0>(p) | vget_lane_u32::<1>(p);
            (total, bits)
        }
    }

    #[inline]
    pub(super) unsafe fn fill_const_entries(entries: *mut [u64; 2], header: u64, count: usize) {
        unsafe {
            let pair = [header, 0u64];
            let v = vld1q_u64(pair.as_ptr());
            let mut dst = entries.cast::<u64>();
            let mut i = 0;
            while i + 4 <= count {
                vst1q_u64(dst, v);
                vst1q_u64(dst.add(2), v);
                vst1q_u64(dst.add(4), v);
                vst1q_u64(dst.add(6), v);
                dst = dst.add(8);
                i += 4;
            }
            while i < count {
                vst1q_u64(dst, v);
                dst = dst.add(2);
                i += 1;
            }
        }
    }

    #[inline]
    pub(super) fn sum_and_or(lengths: &[u32]) -> (u64, u32) {
        unsafe {
            let mut sum0 = vdupq_n_u64(0);
            let mut sum1 = vdupq_n_u64(0);
            let mut or0 = vdupq_n_u32(0);
            let mut or1 = vdupq_n_u32(0);
            let mut src = lengths.as_ptr();
            let mut i = 0;
            let n = lengths.len();
            while i < n {
                let v0 = vld1q_u32(src);
                let v1 = vld1q_u32(src.add(4));
                or0 = vorrq_u32(or0, v0);
                or1 = vorrq_u32(or1, v1);
                sum0 = vpadalq_u32(sum0, v0);
                sum1 = vpadalq_u32(sum1, v1);
                src = src.add(8);
                i += 8;
            }
            let total = vaddvq_u64(vaddq_u64(sum0, sum1));
            let or_all = vorrq_u32(or0, or1);
            let p = vorr_u32(vget_low_u32(or_all), vget_high_u32(or_all));
            let bits = vget_lane_u32::<0>(p) | vget_lane_u32::<1>(p);
            (total, bits)
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod simd_la_avx2 {
    use std::arch::x86_64::*;

    #[inline(always)]
    unsafe fn prefix4_u64(x: __m256i) -> __m256i {
        unsafe {
            let t1 = _mm256_add_epi64(x, _mm256_slli_si256::<8>(x));
            let lo_sum = _mm256_unpackhi_epi64(t1, t1);
            let lo_to_hi = _mm256_permute2x128_si256::<0x08>(lo_sum, lo_sum);
            _mm256_add_epi64(t1, lo_to_hi)
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn emit_entries(
        lengths: &[u32],
        base_ptr: *const u8,
        ascii: bool,
        entries: *mut [u64; 2],
    ) -> (u64, u32) {
        unsafe {
            let zero = _mm256_setzero_si256();
            let v_base = _mm256_set1_epi64x(base_ptr as i64);
            let v_one = _mm256_set1_epi32(1);
            let v_two = _mm256_set1_epi32(2);
            let v_three = _mm256_set1_epi32(3);
            let mut carry = _mm256_setzero_si256();
            let mut bits_or = _mm256_setzero_si256();
            let mut src = lengths.as_ptr();
            let mut dst = entries.cast::<__m256i>();
            let n = lengths.len();
            let mut i = 0;
            while i < n {
                let len8 = _mm256_loadu_si256(src.cast::<__m256i>());
                bits_or = _mm256_or_si256(bits_or, len8);
                let flags = if ascii {
                    v_three
                } else {
                    _mm256_or_si256(
                        v_one,
                        _mm256_and_si256(_mm256_cmpeq_epi32(len8, zero), v_two),
                    )
                };
                let hdr8 = _mm256_or_si256(_mm256_slli_epi32::<4>(len8), flags);
                let hdr0 = _mm256_cvtepu32_epi64(_mm256_castsi256_si128(hdr8));
                let hdr1 = _mm256_cvtepu32_epi64(_mm256_extracti128_si256::<1>(hdr8));

                let l0 = _mm256_cvtepu32_epi64(_mm256_castsi256_si128(len8));
                let l1 = _mm256_cvtepu32_epi64(_mm256_extracti128_si256::<1>(len8));
                let p0 = prefix4_u64(l0);
                let p1 = prefix4_u64(l1);
                let excl0 = _mm256_sub_epi64(p0, l0);
                let excl1 = _mm256_sub_epi64(p1, l1);
                let s0 = _mm256_permute4x64_epi64::<0xFF>(p0);
                let s1 = _mm256_permute4x64_epi64::<0xFF>(p1);
                let c = carry;
                let ptr0 = _mm256_add_epi64(v_base, _mm256_add_epi64(c, excl0));
                let ptr1 =
                    _mm256_add_epi64(v_base, _mm256_add_epi64(_mm256_add_epi64(c, s0), excl1));
                carry = _mm256_add_epi64(c, _mm256_add_epi64(s0, s1));

                let lo0 = _mm256_unpacklo_epi64(hdr0, ptr0);
                let hi0 = _mm256_unpackhi_epi64(hdr0, ptr0);
                _mm256_storeu_si256(dst, _mm256_permute2x128_si256::<0x20>(lo0, hi0));
                _mm256_storeu_si256(dst.add(1), _mm256_permute2x128_si256::<0x31>(lo0, hi0));

                let lo1 = _mm256_unpacklo_epi64(hdr1, ptr1);
                let hi1 = _mm256_unpackhi_epi64(hdr1, ptr1);
                _mm256_storeu_si256(dst.add(2), _mm256_permute2x128_si256::<0x20>(lo1, hi1));
                _mm256_storeu_si256(dst.add(3), _mm256_permute2x128_si256::<0x31>(lo1, hi1));

                src = src.add(8);
                dst = dst.add(4);
                i += 8;
            }
            let total = _mm_cvtsi128_si64(_mm256_castsi256_si128(carry)) as u64;
            let or128 = _mm_or_si128(
                _mm256_castsi256_si128(bits_or),
                _mm256_extracti128_si256::<1>(bits_or),
            );
            let or64 = _mm_or_si128(or128, _mm_shuffle_epi32::<0x4E>(or128));
            let or32 = _mm_or_si128(or64, _mm_shuffle_epi32::<0xB1>(or64));
            (total, _mm_cvtsi128_si32(or32) as u32)
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn emit_aux_only_entries(
        lengths: &[u32],
        ascii: bool,
        entries: *mut [u64; 2],
    ) -> (u64, u32) {
        unsafe {
            let zero = _mm256_setzero_si256();
            let v_one = _mm256_set1_epi32(1);
            let v_two = _mm256_set1_epi32(2);
            let v_three = _mm256_set1_epi32(3);
            let mut sum0 = _mm256_setzero_si256();
            let mut sum1 = _mm256_setzero_si256();
            let mut bits_or = _mm256_setzero_si256();
            let mut src = lengths.as_ptr();
            let mut dst = entries.cast::<__m256i>();
            let n = lengths.len();
            let mut i = 0;
            while i < n {
                let len8 = _mm256_loadu_si256(src.cast::<__m256i>());
                bits_or = _mm256_or_si256(bits_or, len8);
                sum0 = _mm256_add_epi64(sum0, _mm256_cvtepu32_epi64(_mm256_castsi256_si128(len8)));
                sum1 = _mm256_add_epi64(
                    sum1,
                    _mm256_cvtepu32_epi64(_mm256_extracti128_si256::<1>(len8)),
                );
                let flags = if ascii {
                    v_three
                } else {
                    _mm256_or_si256(
                        v_one,
                        _mm256_and_si256(_mm256_cmpeq_epi32(len8, zero), v_two),
                    )
                };
                let hdr8 = _mm256_or_si256(_mm256_slli_epi32::<4>(len8), flags);
                let hdr0 = _mm256_cvtepu32_epi64(_mm256_castsi256_si128(hdr8));
                let hdr1 = _mm256_cvtepu32_epi64(_mm256_extracti128_si256::<1>(hdr8));

                let lo0 = _mm256_unpacklo_epi64(hdr0, zero);
                let hi0 = _mm256_unpackhi_epi64(hdr0, zero);
                _mm256_storeu_si256(dst, _mm256_permute2x128_si256::<0x20>(lo0, hi0));
                _mm256_storeu_si256(dst.add(1), _mm256_permute2x128_si256::<0x31>(lo0, hi0));

                let lo1 = _mm256_unpacklo_epi64(hdr1, zero);
                let hi1 = _mm256_unpackhi_epi64(hdr1, zero);
                _mm256_storeu_si256(dst.add(2), _mm256_permute2x128_si256::<0x20>(lo1, hi1));
                _mm256_storeu_si256(dst.add(3), _mm256_permute2x128_si256::<0x31>(lo1, hi1));

                src = src.add(8);
                dst = dst.add(4);
                i += 8;
            }
            let s = _mm256_add_epi64(sum0, sum1);
            let s2 = _mm_add_epi64(_mm256_castsi256_si128(s), _mm256_extracti128_si256::<1>(s));
            let s1 = _mm_add_epi64(s2, _mm_unpackhi_epi64(s2, s2));
            let total = _mm_cvtsi128_si64(s1) as u64;

            let or128 = _mm_or_si128(
                _mm256_castsi256_si128(bits_or),
                _mm256_extracti128_si256::<1>(bits_or),
            );
            let or64 = _mm_or_si128(or128, _mm_shuffle_epi32::<0x4E>(or128));
            let or32 = _mm_or_si128(or64, _mm_shuffle_epi32::<0xB1>(or64));
            (total, _mm_cvtsi128_si32(or32) as u32)
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn fill_const_entries(entries: *mut [u64; 2], header: u64, count: usize) {
        unsafe {
            let hdr = header as i64;
            let v = _mm256_set_epi64x(0, hdr, 0, hdr);
            let mut dst = entries.cast::<__m256i>();
            let mut i = 0;
            while i + 8 <= count {
                _mm256_storeu_si256(dst, v);
                _mm256_storeu_si256(dst.add(1), v);
                _mm256_storeu_si256(dst.add(2), v);
                _mm256_storeu_si256(dst.add(3), v);
                dst = dst.add(4);
                i += 8;
            }
            while i + 2 <= count {
                _mm256_storeu_si256(dst, v);
                dst = dst.add(1);
                i += 2;
            }
            if i < count {
                entries.add(i).write_unaligned([header, 0]);
            }
        }
    }

    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn sum_and_or(lengths: &[u32]) -> (u64, u32) {
        unsafe {
            let mut sum0 = _mm256_setzero_si256();
            let mut sum1 = _mm256_setzero_si256();
            let mut bits_or = _mm256_setzero_si256();
            let mut src = lengths.as_ptr();
            let mut i = 0;
            let n = lengths.len();
            while i < n {
                let v = _mm256_loadu_si256(src.cast::<__m256i>());
                bits_or = _mm256_or_si256(bits_or, v);
                sum0 = _mm256_add_epi64(sum0, _mm256_cvtepu32_epi64(_mm256_castsi256_si128(v)));
                sum1 = _mm256_add_epi64(
                    sum1,
                    _mm256_cvtepu32_epi64(_mm256_extracti128_si256::<1>(v)),
                );
                src = src.add(8);
                i += 8;
            }
            let s = _mm256_add_epi64(sum0, sum1);
            let s2 = _mm_add_epi64(_mm256_castsi256_si128(s), _mm256_extracti128_si256::<1>(s));
            let s1 = _mm_add_epi64(s2, _mm_unpackhi_epi64(s2, s2));
            let total = _mm_cvtsi128_si64(s1) as u64;

            let or128 = _mm_or_si128(
                _mm256_castsi256_si128(bits_or),
                _mm256_extracti128_si256::<1>(bits_or),
            );
            let or64 = _mm_or_si128(or128, _mm_shuffle_epi32::<0x4E>(or128));
            let or32 = _mm_or_si128(or64, _mm_shuffle_epi32::<0xB1>(or64));
            (total, _mm_cvtsi128_si32(or32) as u32)
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod simd_la_avx512 {
    use std::arch::x86_64::*;

    static PERM2_I64: [i64; 8] = [0, 0, 1, 1, 0, 0, 5, 5];
    static PERM4_I64: [i64; 8] = [0, 0, 0, 0, 3, 3, 3, 3];
    static INTERLEAVE_LO: [i64; 8] = [0, 8, 1, 9, 2, 10, 3, 11];
    static INTERLEAVE_HI: [i64; 8] = [4, 12, 5, 13, 6, 14, 7, 15];

    #[inline(always)]
    unsafe fn prefix8_u64(x: __m512i, perm2: __m512i, perm4: __m512i) -> __m512i {
        unsafe {
            let t1 = _mm512_add_epi64(x, _mm512_bslli_epi128::<8>(x));
            let t2 = _mm512_add_epi64(t1, _mm512_maskz_permutexvar_epi64(0xCC, perm2, t1));
            _mm512_add_epi64(t2, _mm512_maskz_permutexvar_epi64(0xF0, perm4, t2))
        }
    }

    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
    pub(super) unsafe fn emit_entries(
        lengths: &[u32],
        base_ptr: *const u8,
        ascii: bool,
        entries: *mut [u64; 2],
    ) -> (u64, u32) {
        unsafe {
            let zero = _mm512_setzero_si512();
            let v_base = _mm512_set1_epi64(base_ptr as i64);
            let v_one = _mm512_set1_epi32(1);
            let v_three = _mm512_set1_epi32(3);
            let perm2 = _mm512_loadu_si512(PERM2_I64.as_ptr().cast::<__m512i>());
            let perm4 = _mm512_loadu_si512(PERM4_I64.as_ptr().cast::<__m512i>());
            let idx7 = _mm512_set1_epi64(7);
            let ilo = _mm512_loadu_si512(INTERLEAVE_LO.as_ptr().cast::<__m512i>());
            let ihi = _mm512_loadu_si512(INTERLEAVE_HI.as_ptr().cast::<__m512i>());
            let mut carry = _mm512_setzero_si512();
            let mut bits_or = _mm512_setzero_si512();
            let mut src = lengths.as_ptr();
            let mut dst = entries.cast::<__m512i>();
            let n = lengths.len();
            let mut i = 0;
            while i < n {
                let len16 = _mm512_loadu_si512(src.cast::<__m512i>());
                bits_or = _mm512_or_si512(bits_or, len16);
                let flags = if ascii {
                    v_three
                } else {
                    let is_zero = _mm512_cmpeq_epi32_mask(len16, zero);
                    _mm512_mask_blend_epi32(is_zero, v_one, v_three)
                };
                let hdr16 = _mm512_or_si512(_mm512_slli_epi32::<4>(len16), flags);
                let hdr0 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(hdr16));
                let hdr1 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(hdr16));

                let l0 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(len16));
                let l1 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(len16));
                let p0 = prefix8_u64(l0, perm2, perm4);
                let p1 = prefix8_u64(l1, perm2, perm4);
                let excl0 = _mm512_sub_epi64(p0, l0);
                let excl1 = _mm512_sub_epi64(p1, l1);
                let s0 = _mm512_permutexvar_epi64(idx7, p0);
                let s1 = _mm512_permutexvar_epi64(idx7, p1);
                let c = carry;
                let ptr0 = _mm512_add_epi64(v_base, _mm512_add_epi64(c, excl0));
                let ptr1 =
                    _mm512_add_epi64(v_base, _mm512_add_epi64(_mm512_add_epi64(c, s0), excl1));
                carry = _mm512_add_epi64(c, _mm512_add_epi64(s0, s1));

                _mm512_storeu_si512(dst, _mm512_permutex2var_epi64(hdr0, ilo, ptr0));
                _mm512_storeu_si512(dst.add(1), _mm512_permutex2var_epi64(hdr0, ihi, ptr0));
                _mm512_storeu_si512(dst.add(2), _mm512_permutex2var_epi64(hdr1, ilo, ptr1));
                _mm512_storeu_si512(dst.add(3), _mm512_permutex2var_epi64(hdr1, ihi, ptr1));

                src = src.add(16);
                dst = dst.add(4);
                i += 16;
            }
            let total = _mm_cvtsi128_si64(_mm512_castsi512_si128(carry)) as u64;
            let bits = _mm512_reduce_or_epi32(bits_or) as u32;
            (total, bits)
        }
    }

    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
    pub(super) unsafe fn emit_aux_only_entries(
        lengths: &[u32],
        ascii: bool,
        entries: *mut [u64; 2],
    ) -> (u64, u32) {
        unsafe {
            let zero = _mm512_setzero_si512();
            let v_one = _mm512_set1_epi32(1);
            let v_three = _mm512_set1_epi32(3);
            let ilo = _mm512_loadu_si512(INTERLEAVE_LO.as_ptr().cast::<__m512i>());
            let ihi = _mm512_loadu_si512(INTERLEAVE_HI.as_ptr().cast::<__m512i>());
            let mut sum0 = _mm512_setzero_si512();
            let mut sum1 = _mm512_setzero_si512();
            let mut bits_or = _mm512_setzero_si512();
            let mut src = lengths.as_ptr();
            let mut dst = entries.cast::<__m512i>();
            let n = lengths.len();
            let mut i = 0;
            while i < n {
                let len16 = _mm512_loadu_si512(src.cast::<__m512i>());
                bits_or = _mm512_or_si512(bits_or, len16);
                sum0 = _mm512_add_epi64(sum0, _mm512_cvtepu32_epi64(_mm512_castsi512_si256(len16)));
                sum1 = _mm512_add_epi64(
                    sum1,
                    _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(len16)),
                );
                let flags = if ascii {
                    v_three
                } else {
                    let is_zero = _mm512_cmpeq_epi32_mask(len16, zero);
                    _mm512_mask_blend_epi32(is_zero, v_one, v_three)
                };
                let hdr16 = _mm512_or_si512(_mm512_slli_epi32::<4>(len16), flags);
                let hdr0 = _mm512_cvtepu32_epi64(_mm512_castsi512_si256(hdr16));
                let hdr1 = _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(hdr16));

                _mm512_storeu_si512(dst, _mm512_permutex2var_epi64(hdr0, ilo, zero));
                _mm512_storeu_si512(dst.add(1), _mm512_permutex2var_epi64(hdr0, ihi, zero));
                _mm512_storeu_si512(dst.add(2), _mm512_permutex2var_epi64(hdr1, ilo, zero));
                _mm512_storeu_si512(dst.add(3), _mm512_permutex2var_epi64(hdr1, ihi, zero));

                src = src.add(16);
                dst = dst.add(4);
                i += 16;
            }
            let total = _mm512_reduce_add_epi64(_mm512_add_epi64(sum0, sum1)) as u64;
            let bits = _mm512_reduce_or_epi32(bits_or) as u32;
            (total, bits)
        }
    }

    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
    pub(super) unsafe fn fill_const_entries(entries: *mut [u64; 2], header: u64, count: usize) {
        unsafe {
            let hdr = header as i64;
            let v = _mm512_set_epi64(0, hdr, 0, hdr, 0, hdr, 0, hdr);
            let mut dst = entries.cast::<__m512i>();
            let mut i = 0;
            while i + 16 <= count {
                _mm512_storeu_si512(dst, v);
                _mm512_storeu_si512(dst.add(1), v);
                _mm512_storeu_si512(dst.add(2), v);
                _mm512_storeu_si512(dst.add(3), v);
                dst = dst.add(4);
                i += 16;
            }
            while i + 4 <= count {
                _mm512_storeu_si512(dst, v);
                dst = dst.add(1);
                i += 4;
            }
            while i < count {
                entries.add(i).write_unaligned([header, 0]);
                i += 1;
            }
        }
    }

    #[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq")]
    pub(super) unsafe fn sum_and_or(lengths: &[u32]) -> (u64, u32) {
        unsafe {
            let mut sum0 = _mm512_setzero_si512();
            let mut sum1 = _mm512_setzero_si512();
            let mut bits_or = _mm512_setzero_si512();
            let mut src = lengths.as_ptr();
            let mut i = 0;
            let n = lengths.len();
            while i < n {
                let v = _mm512_loadu_si512(src.cast::<__m512i>());
                bits_or = _mm512_or_si512(bits_or, v);
                sum0 = _mm512_add_epi64(sum0, _mm512_cvtepu32_epi64(_mm512_castsi512_si256(v)));
                sum1 = _mm512_add_epi64(
                    sum1,
                    _mm512_cvtepu32_epi64(_mm512_extracti64x4_epi64::<1>(v)),
                );
                src = src.add(16);
                i += 16;
            }
            let total = _mm512_reduce_add_epi64(_mm512_add_epi64(sum0, sum1)) as u64;
            let bits = _mm512_reduce_or_epi32(bits_or) as u32;
            (total, bits)
        }
    }
}

/// The values of a DELTA_LENGTH_BYTE_ARRAY page: their lengths, as deltas, and behind all of these
/// their bytes. A value has at most `MAX` bytes, one less than a power of 2.
///
/// A pack that only some values are read of is kept as lengths and places in the page, all of them
/// tested as the pack is loaded: to read a value or to skip some within the pack costs an index.
pub(crate) struct DeltaLengthValues<'a, const MAX: u32> {
    /// The encoded values of the page (or, for aux-only partial decompression, a prefix containing
    /// the complete `DELTA_BINARY_PACKED` lengths block).
    data: &'a [u8],
    /// Full uncompressed byte length of the values section of the page (equals `data.len()` for
    /// full pages, or `full_uncompressed_values_len >= data.len()` for partial prefixes).
    logical_len: usize,
    packs: DeltaPacks<'a, u32>,
    tier: Tier,
    /// The length before those of the pack.
    before: u32,
    /// The lengths of the values of the pack, or only the last one, which is what the next pack
    /// starts from: before the first pack, the first length of the page, which the page holds
    /// itself.
    lengths: [u32; PACK],
    /// Where the values of the pack start in the data.
    offsets: [usize; PACK],
    /// Where the values of the next pack start in the data. Valid once `is_located` is true:
    /// locating walks all length blocks unless `resume` sets the byte offset directly.
    end: usize,
    /// Whether `end` (and the initial offset for the first value) has been established.
    is_located: bool,
    /// The next value of the pack to read, `PACK` behind the last one.
    index: usize,
    /// The values of the pack before the first one that has no valid length, leaves the page or is
    /// none of the page. The last pack of a page may hold anything behind the last value.
    valid: usize,
    /// How many values the page has from the first one of the pack on.
    left: usize,
    /// Total non-null values declared by the delta-binary-packed length header.
    total_values: usize,
}

/// The lengths of up to `BATCH_PACKS` packs.
type LengthBatch = [MaybeUninit<u32>; BATCH_PACKS * PACK];

impl<'a, const MAX: u32> DeltaLengthValues<'a, MAX> {
    const VALID_MAX: () = assert!(
        (MAX as u64 + 1).is_power_of_two() && MAX <= i32::MAX as u32,
        "DeltaLengthValues MAX must be one less than a power of two and fit in i32"
    );

    pub fn try_new(data: &'a [u8], tier: Tier) -> ParquetResult<Self> {
        Self::try_new_with_logical_len(data, data.len(), tier)
    }

    pub fn try_new_with_logical_len(
        data: &'a [u8],
        logical_len: usize,
        tier: Tier,
    ) -> ParquetResult<Self> {
        let () = Self::VALID_MAX;
        if logical_len < data.len() {
            return Err(outside_page());
        }
        let (miniblocks, first_length): (MiniblockIterator<u32>, _) =
            MiniblockIterator::try_new(data)?;
        let mut lengths = [0; PACK];
        // The first value is the last one of a pack of its own. A page without a value (an empty
        // buffer or a value_count=0 header) starts behind that pack: a request for a value fails for
        // want of another one, and NULLs need none.
        let (index, valid) = if miniblocks.has_values {
            lengths[PACK - 1] = first_length;
            (PACK - 1, 0)
        } else {
            (PACK, PACK)
        };
        let total_values = miniblocks.value_count();
        let left = total_values.saturating_add(PACK - 1).max(PACK);
        Ok(Self {
            data,
            logical_len,
            packs: DeltaPacks::new(miniblocks),
            tier,
            before: 0,
            lengths,
            offsets: [0; PACK],
            end: 0,
            is_located: false,
            index,
            valid,
            left,
            total_values,
        })
    }

    /// Total non-null values declared by the `DELTA_BINARY_PACKED` length header.
    #[inline(always)]
    pub(crate) fn total_values(&self) -> usize {
        self.total_values
    }

    /// Locates the start of the concatenated string payload bytes in `data` by jumping past all
    /// `DELTA_BINARY_PACKED` length blocks in O(miniblocks) while validating bitwidths, without
    /// unpacking any lengths. Must be called on a freshly constructed `DeltaLengthValues`.
    pub(crate) fn locate_validated(&mut self) -> ParquetResult<usize> {
        if self.total_values == 0 {
            self.is_located = true;
            self.end = self.data.len();
            return Ok(self.data.len());
        }
        let start = self.packs.end_offset_validated()?;
        if start > self.logical_len {
            return Err(outside_page());
        }
        self.offsets[PACK - 1] = start;
        self.end = start.saturating_add(self.lengths[PACK - 1] as usize);
        self.is_located = true;
        self.valid = self.count_valid();
        Ok(start)
    }

    /// Returns the byte offset in `data` where the next unread value starts.
    #[inline(always)]
    pub(crate) fn current_byte_offset(&self) -> usize {
        self.offsets.get(self.index).copied().unwrap_or(self.end)
    }

    /// Advances `*cur_val` (bounded by `val_hi`) until finding the value `v` whose payload byte
    /// span `[row_start, row_end)` in `data` contains `abs_byte_off` (`row_start <= abs_byte_off
    /// < row_end`). Skips full 32-value packs whose cumulative end is `<= abs_byte_off` using SIMD
    /// delta decode + horizontal sum without computing per-row offsets. Leaves `*cur_val` and
    /// `self` positioned at `v + 1`.
    pub(crate) fn locate_byte_offset(
        &mut self,
        abs_byte_off: usize,
        cur_val: &mut usize,
        val_hi: usize,
    ) -> ParquetResult<Option<(usize, usize, usize)>> {
        debug_assert!(self.is_located);
        while *cur_val < val_hi {
            if self.index < PACK {
                let avail = (PACK - self.index).min(val_hi - *cur_val);
                let end_idx = self.index + avail;
                if end_idx > self.valid {
                    self.check(end_idx)?;
                }
                let last_end = self.offsets[end_idx - 1] + self.lengths[end_idx - 1] as usize;
                if last_end <= abs_byte_off {
                    *cur_val += avail;
                    self.index = end_idx;
                    continue;
                }
                for i in self.index..end_idx {
                    let row_start = self.offsets[i];
                    let row_end = row_start + self.lengths[i] as usize;
                    if row_end > abs_byte_off {
                        let v = *cur_val + (i - self.index);
                        *cur_val = v + 1;
                        self.index = i + 1;
                        return Ok(Some((v, row_start, row_end)));
                    }
                }
                *cur_val += avail;
                self.index = end_idx;
                continue;
            }
            if self.left <= PACK {
                return Err(not_enough_values());
            }
            let last = self.lengths[PACK - 1];
            let (data, num_bits, min_delta, _) = self.packs.next_miniblock_chunk(1)?;
            // SAFETY: `self.lengths` holds `PACK` `u32` elements (same layout as `i32`).
            unsafe {
                decode_i32_chunk(
                    self.tier,
                    data,
                    num_bits,
                    min_delta as i32,
                    last as i32,
                    1,
                    self.lengths.as_mut_ptr().cast::<i32>(),
                );
            }
            self.before = last;
            self.left = self.left.saturating_sub(PACK);
            if self.left >= PACK && val_hi - *cur_val >= PACK {
                let (sum, bits) = sum_and_or_lengths(self.tier, &self.lengths);
                if bits <= MAX {
                    if let Some(new_end) = usize::try_from(sum)
                        .ok()
                        .and_then(|s| self.end.checked_add(s))
                        .filter(|&e| e <= self.logical_len)
                    {
                        if new_end <= abs_byte_off {
                            self.end = new_end;
                            self.index = PACK;
                            self.valid = PACK;
                            *cur_val += PACK;
                            continue;
                        }
                        let mut off = self.end;
                        for (&length, slot) in self.lengths.iter().zip(&mut self.offsets) {
                            *slot = off;
                            off += length as usize;
                        }
                        self.end = new_end;
                        self.index = 0;
                        self.valid = PACK;
                        continue;
                    }
                }
            }
            let mut end = self.end;
            let mut bits = 0u32;
            for (&length, slot) in self.lengths.iter().zip(&mut self.offsets) {
                *slot = end;
                end = end.saturating_add(length as usize);
                bits |= length;
            }
            self.end = end;
            self.index = 0;
            self.valid = if bits <= MAX && end <= self.logical_len && self.left >= PACK {
                PACK
            } else {
                self.count_valid()
            };
        }
        Ok(None)
    }

    /// Finds where the bytes of the first value start.
    fn locate(&mut self) -> ParquetResult<()> {
        let start = self.packs.end_offset()?;
        self.offsets[PACK - 1] = start;
        self.end = start.saturating_add(self.lengths[PACK - 1] as usize);
        self.is_located = true;
        self.valid = self.count_valid();
        Ok(())
    }

    /// The values of the pack before the first invalid one, see [`Self::valid`].
    fn count_valid(&self) -> usize {
        self.lengths
            .iter()
            .zip(&self.offsets)
            .take(self.left)
            .take_while(|&(&length, &offset)| {
                length <= MAX
                    && offset
                        .checked_add(length as usize)
                        .is_some_and(|end| end <= self.logical_len)
            })
            .count()
    }

    /// Fails unless the values of the pack before `index` are valid, which [`Self::valid`] denies.
    #[cold]
    fn check(&mut self, index: usize) -> ParquetResult<()> {
        if !self.is_located {
            self.locate()?;
            if index <= self.valid {
                return Ok(());
            }
        }
        Err(match self.lengths.get(self.valid) {
            _ if self.valid >= self.left => not_enough_values(),
            Some(&length) if length > MAX => fmt_err!(
                Layout,
                "invalid string length in DELTA_LENGTH_BYTE_ARRAY page: {}",
                length as i32
            ),
            _ => outside_page(),
        })
    }

    #[inline]
    fn load_pack(&mut self) -> ParquetResult<()> {
        let last = self.lengths[PACK - 1];
        let (data, num_bits, min_delta, _) = self.packs.next_miniblock_chunk(1)?;
        // SAFETY: `self.lengths` holds `PACK` `u32` elements (same layout as `i32`).
        unsafe {
            decode_i32_chunk(
                self.tier,
                data,
                num_bits,
                min_delta as i32,
                last as i32,
                1,
                self.lengths.as_mut_ptr().cast::<i32>(),
            );
        }
        // the sums do not overflow: a pack is loaded only behind a valid one, which ends in the page
        let mut end = self.end;
        let mut bits = 0;
        for (&length, offset) in self.lengths.iter().zip(&mut self.offsets) {
            *offset = end;
            end = end.saturating_add(length as usize);
            bits |= length;
        }
        self.before = last;
        self.end = end;
        self.index = 0;
        self.left = self.left.saturating_sub(PACK);
        self.valid = if bits <= MAX && end <= self.logical_len && self.left >= PACK {
            PACK
        } else {
            self.count_valid()
        };
        Ok(())
    }

    /// The next `count` values of the pack: their lengths, and where they start in the data.
    #[inline(always)]
    fn take(&mut self, count: usize) -> ParquetResult<(&[u32], &[usize])> {
        let range = self.index..self.index + count;
        if range.end > self.valid {
            self.check(range.end)?;
        }
        self.index = range.end;
        Ok((&self.lengths[range.clone()], &self.offsets[range]))
    }

    /// The next value together with the remaining page tail starting at it (`len <= tail.len()`).
    #[inline(always)]
    pub fn next_tail(&mut self) -> ParquetResult<(&'a [u8], usize)> {
        if self.index == PACK {
            self.load_pack()?;
        }
        let index = self.index;
        if index >= self.valid {
            self.check(index + 1)?;
        }
        self.index = index + 1;
        // SAFETY: the value is one of the pack, and a valid one, so `offset + length <= self.data.len()`.
        unsafe {
            let offset = *self.offsets.get_unchecked(index);
            let length = *self.lengths.get_unchecked(index) as usize;
            Ok((self.data.get_unchecked(offset..), length))
        }
    }

    /// The next value.
    #[inline(always)]
    pub fn next(&mut self) -> ParquetResult<&'a [u8]> {
        let (tail, len) = self.next_tail()?;
        // SAFETY: `next_tail` guarantees `len <= tail.len()`.
        Ok(unsafe { tail.get_unchecked(..len) })
    }

    /// Reads the lengths of the next `count` packs, each of which is read whole, and gives `read`
    /// those of a few packs at a time and the remaining page bytes from where their values start.
    /// `read` returns the sum and the bitwise or of the lengths.
    #[inline(always)]
    fn read_packs(
        &mut self,
        mut count: usize,
        mut read: impl FnMut(&[u32], &[u8]) -> (u64, u32),
    ) -> ParquetResult<()> {
        self.leave(count)?;
        let mut batch = [const { MaybeUninit::uninit() }; BATCH_PACKS * PACK];
        while count > 0 {
            let chunk = self.packs.next_miniblock_chunk(count)?;
            self.read_chunk(chunk, &mut batch, &mut read)?;
            count -= chunk.3;
        }
        Ok(())
    }

    /// [`Self::read_packs`] for packs that nothing reads.
    fn skip_packs(&mut self, mut count: usize) -> ParquetResult<()> {
        self.leave(count)?;
        let tier = self.tier;
        let mut batch = [const { MaybeUninit::uninit() }; BATCH_PACKS * PACK];
        while count > 0 {
            let chunk = self.packs.next_miniblock_chunk(count)?;
            if !self.skip_steps(chunk)? {
                self.read_chunk(chunk, &mut batch, &mut |lengths, _| {
                    sum_and_or_lengths(tier, lengths)
                })?;
            }
            count -= chunk.3;
        }
        Ok(())
    }

    /// Makes the last one of the next `count` packs the pack, all of whose values are read.
    #[inline(always)]
    fn leave(&mut self, count: usize) -> ParquetResult<()> {
        let values = count * PACK;
        if values > self.left.saturating_sub(PACK) {
            return Err(not_enough_values());
        }
        self.left -= values;
        Ok(())
    }

    #[inline(always)]
    fn read_chunk(
        &mut self,
        (data, num_bits, min_delta, packs): (&[u8], usize, u32, usize),
        batch: &mut LengthBatch,
        read: &mut impl FnMut(&[u32], &[u8]) -> (u64, u32),
    ) -> ParquetResult<()> {
        let pack_bytes = PACK / 8 * num_bits;
        for first in (0..packs).step_by(BATCH_PACKS) {
            let packs = (packs - first).min(BATCH_PACKS);
            // SAFETY: the batch has room for as many packs, and the decode writes all their lengths.
            let (last, lengths) = unsafe {
                let last = decode_i32_chunk(
                    self.tier,
                    &data[first * pack_bytes..(first + packs) * pack_bytes],
                    num_bits,
                    min_delta as i32,
                    self.lengths[PACK - 1] as i32,
                    packs,
                    batch.as_mut_ptr().cast::<i32>(),
                );
                (last, batch[..packs * PACK].assume_init_ref())
            };
            let remaining = self.data.get(self.end..).unwrap_or(&[]);
            let (sum, bits) = read(lengths, remaining);
            let end = usize::try_from(sum)
                .ok()
                .and_then(|sum| self.end.checked_add(sum));
            let Some(end) = end.filter(|&end| end <= self.logical_len && bits <= MAX) else {
                return Err(outside_page());
            };
            self.end = end;
            self.lengths[PACK - 1] = last as u32;
        }
        Ok(())
    }

    /// Skips the packs of a chunk whose lengths are all equally far apart, by the sum of them alone.
    /// Returns whether they are, and fails if any length in the arithmetic progression is invalid.
    #[inline(always)]
    fn skip_steps(
        &mut self,
        (_, num_bits, min_delta, packs): (&[u8], usize, u32, usize),
    ) -> ParquetResult<bool> {
        const { assert!(MAX <= i32::MAX as u32) };
        if num_bits != 0 {
            return Ok(false);
        }
        let count = (packs * PACK) as i128;
        let step = (min_delta as i32) as i128;
        let first = self.lengths[PACK - 1] as i128 + step;
        let last = self.lengths[PACK - 1] as i128 + count * step;
        let valid = 0..=MAX as i128;
        if !valid.contains(&first) || !valid.contains(&last) {
            return Err(outside_page());
        }
        self.end = usize::try_from((first + last) * count / 2)
            .ok()
            .and_then(|sum| self.end.checked_add(sum))
            .filter(|&end| end <= self.logical_len)
            .ok_or_else(outside_page)?;
        self.lengths[PACK - 1] = last as u32;
        Ok(true)
    }

    #[inline]
    pub fn skip(&mut self, count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        let left = PACK - self.index;
        self.take(count.min(left))?;
        if count <= left {
            return Ok(());
        }
        let count = count - left;
        self.skip_packs(count / PACK)?;
        let rest = count % PACK;
        if rest > 0 {
            self.load_pack()?;
            self.take(rest)?;
        }
        Ok(())
    }

    /// How many bytes the values have that are not read yet, or more.
    pub fn data_size(&mut self) -> ParquetResult<usize> {
        if !self.is_located {
            self.locate()?;
        }
        let start = self.offsets.get(self.index).copied().unwrap_or(self.end);
        Ok(self.logical_len.saturating_sub(start))
    }

    /// See [`Pushable::position`].
    pub fn position(&self, read: usize) -> ValuePosition {
        if read == 0 {
            return ValuePosition::default();
        }
        if self.index == PACK {
            return ValuePosition {
                values: read,
                offset: self.packs.next_block_offset(),
                last: self.lengths[PACK - 1] as i64,
                bytes: self.end,
            };
        }
        ValuePosition {
            values: read - self.index,
            offset: self.packs.block_offset(),
            last: self.before as i64,
            bytes: self.offsets[0],
        }
    }

    /// See [`Pushable::resume`].
    pub fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        if at.values > 0 {
            let last = u32::try_from(at.last)
                .ok()
                .filter(|&len| len <= MAX)
                .ok_or_else(|| {
                    fmt_err!(
                        Layout,
                        "invalid string length in DELTA_LENGTH_BYTE_ARRAY page: {}",
                        at.last
                    )
                })?;
            if at.bytes > self.logical_len {
                return Err(outside_page());
            }
            self.packs.resume(at.values, at.offset)?;
            self.lengths[PACK - 1] = last;
            self.end = at.bytes;
            self.is_located = true;
            (self.index, self.valid) = (PACK, PACK);
            self.left = self.left.saturating_sub(at.values - 1).max(PACK);
        }
        Ok(())
    }
}

#[cold]
fn not_enough_values() -> ParquetError {
    fmt_err!(Layout, "not enough values to iterate")
}

#[cold]
fn outside_page() -> ParquetError {
    fmt_err!(Layout, "string data extends beyond page boundary")
}

/// Clears the ASCII flag bit (bit 1) on every emitted `VarcharSlice` entry whose payload bytes
/// contain a non-ASCII byte (`>= 0x80`).
///
/// # Safety
/// `entries` points to `lengths.len()` initialized `[u64; 2]` aux entries and the sum of `lengths`
/// equals `bytes.len()`.
#[cold]
#[inline(never)]
unsafe fn clear_non_ascii_flags(entries: *mut [u64; 2], lengths: &[u32], bytes: &[u8], tier: Tier) {
    let mut offset = 0usize;
    for (i, &len) in lengths.iter().enumerate() {
        let len = len as usize;
        let end = offset + len;
        if len > 0
            && !crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier(
                &bytes[offset..end],
                tier,
            )
        {
            // SAFETY: `i < lengths.len()` and `entries` holds initialized entries for this chunk.
            unsafe {
                let mut entry = entries.add(i).read_unaligned();
                entry[0] &= !2u64;
                entries.add(i).write_unaligned(entry);
            }
        }
        offset = end;
    }
}

/// A VarcharSlice decoder for DELTA_LENGTH_BYTE_ARRAY pages, see [`DeltaLengthValues`]. The entries
/// of a pack that is read whole go straight to the output, and a pack that no row reads costs a
/// weighted sum of its deltas.
pub struct DeltaLAVarcharSliceDecoder<'a> {
    buffers: &'a mut ColumnChunkBuffers,
    values: DeltaLengthValues<'a, MAX_VARCHAR_LENGTH>,
    ascii: bool,
}

impl<'a> DeltaLAVarcharSliceDecoder<'a> {
    pub fn try_new(
        data: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        ascii: bool,
    ) -> ParquetResult<Self> {
        Self::try_new_with_tier(data, buffers, ascii, Tier::detect())
    }

    pub(crate) fn try_new_with_tier(
        data: &'a [u8],
        buffers: &'a mut ColumnChunkBuffers,
        ascii: bool,
        tier: Tier,
    ) -> ParquetResult<Self> {
        let values = DeltaLengthValues::try_new(data, tier)?;
        Ok(Self { buffers, values, ascii })
    }

    /// Writes the entries of the next `n_packs` full packs using vectorized SIMD prefix sums and
    /// interleaved aux stores. When page metadata does not already guarantee ASCII, verifies the
    /// contiguous payload span with SIMD and clears the ASCII flag only on non-ASCII entries.
    #[inline(always)]
    fn push_packs(&mut self, n_packs: usize) -> ParquetResult<()> {
        let mut entries = self.entries();
        let (tier, ascii) = (self.values.tier, self.ascii);
        self.values.read_packs(n_packs, |lengths, remaining| {
            // SAFETY: the decode paths reserve the entries upfront.
            unsafe {
                let (sum, bits) =
                    emit_varchar_slice_entries(tier, lengths, remaining.as_ptr(), true, entries);
                if !ascii && bits <= MAX_VARCHAR_LENGTH {
                    if let Ok(total) = usize::try_from(sum) {
                        if total <= remaining.len()
                            && !crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier(
                                &remaining[..total],
                                tier,
                            )
                        {
                            clear_non_ascii_flags(entries, lengths, &remaining[..total], tier);
                        }
                    }
                }
                entries = entries.add(lengths.len());
                (sum, bits)
            }
        })?;
        self.add_entries(n_packs * PACK);
        Ok(())
    }

    /// Writes the entries of the next `count` values of the pack, for which the entries have room.
    #[inline(always)]
    fn write_entries(&mut self, count: usize) -> ParquetResult<()> {
        let entries = self.entries();
        let (data_slice, ascii, tier) = (self.values.data, self.ascii, self.values.tier);
        let data = data_slice.as_ptr();
        let (lengths, offsets) = self.values.take(count)?;
        let is_span_ascii = ascii || count == 0 || {
            let start = offsets[0];
            let end = offsets[count - 1] + lengths[count - 1] as usize;
            crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier(
                &data_slice[start..end],
                tier,
            )
        };
        for (i, (&length, &offset)) in lengths.iter().zip(offsets).enumerate() {
            let is_ascii = is_span_ascii
                || crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier(
                    &data_slice[offset..offset + length as usize],
                    tier,
                );
            // the header format of VARCHAR
            let header = (length << 4) | if is_ascii { 3 } else { 1 };
            let value = data.wrapping_add(offset);
            // SAFETY: the decode paths reserve the entries upfront.
            unsafe {
                entries
                    .add(i)
                    .write_unaligned([header as u64, value as u64])
            };
        }
        self.add_entries(count);
        Ok(())
    }

    /// Where the next entry goes.
    #[inline(always)]
    fn entries(&mut self) -> *mut [u64; 2] {
        let entries = &mut self.buffers.aux_vec;
        // SAFETY: the end of the entries is in or right behind their memory.
        unsafe { entries.as_mut_ptr().add(entries.len()) }.cast()
    }

    /// Adds the `count` entries that were written behind the last one.
    #[inline(always)]
    fn add_entries(&mut self, count: usize) {
        let entries = &mut self.buffers.aux_vec;
        // SAFETY: the decode paths reserved the entries, and the caller wrote them.
        unsafe { entries.set_len(entries.len() + count * AUX_ENTRY_SIZE) };
    }
}

impl Pushable for DeltaLAVarcharSliceDecoder<'_> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        let bytes = count
            .checked_mul(AUX_ENTRY_SIZE)
            .ok_or_else(|| fmt_err!(Layout, "requested reserve size exceeds usize limits"))?;
        make_room(&mut self.buffers.aux_vec, bytes, 1)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        if self.values.index == PACK {
            self.values.load_pack()?;
        }
        self.write_entries(1)
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        self.push_nulls(1)
    }

    #[inline(always)]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        let entries = self.entries();
        let tier = self.values.tier;
        // SAFETY: the decode paths reserve the entries upfront.
        unsafe { fill_null_entries(tier, entries, count) };
        self.add_entries(count);
        Ok(())
    }

    #[inline(always)]
    fn push_slice(&mut self, mut count: usize) -> ParquetResult<()> {
        while count > 0 {
            if self.values.index == PACK {
                if count >= PACK {
                    let n_packs = count / PACK;
                    self.push_packs(n_packs)?;
                    count -= n_packs * PACK;
                    continue;
                }
                self.values.load_pack()?;
            }
            let entries = count.min(PACK - self.values.index);
            self.write_entries(entries)?;
            count -= entries;
        }
        Ok(())
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.values.skip(count)
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.values.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.values.resume(at)
    }
}

/// Aux-only `VarcharSlice` decoder for `DELTA_LENGTH_BYTE_ARRAY` pages.
///
/// Decodes only the `DELTA_BINARY_PACKED` lengths block (which may come from a partially
/// decompressed page prefix), validates every length against `MAX_VARCHAR_LENGTH` and the
/// full uncompressed page boundary `full_values_len`, and emits `[header_with_len_and_flags, 0]`
/// aux entries using SIMD vector stores without touching trailing UTF-8 string bytes.
pub struct DeltaLAAuxOnlyDecoder<'a> {
    buffers: &'a mut ColumnChunkBuffers,
    values: DeltaLengthValues<'a, MAX_VARCHAR_LENGTH>,
    ascii: bool,
}

impl<'a> DeltaLAAuxOnlyDecoder<'a> {
    pub fn try_new(
        data: &'a [u8],
        full_values_len: usize,
        buffers: &'a mut ColumnChunkBuffers,
        ascii: bool,
    ) -> ParquetResult<Self> {
        Self::try_new_with_tier(data, full_values_len, buffers, ascii, Tier::detect())
    }

    pub(crate) fn try_new_with_tier(
        data: &'a [u8],
        full_values_len: usize,
        buffers: &'a mut ColumnChunkBuffers,
        ascii: bool,
        tier: Tier,
    ) -> ParquetResult<Self> {
        let values = DeltaLengthValues::try_new_with_logical_len(data, full_values_len, tier)?;
        Ok(Self { buffers, values, ascii })
    }

    #[inline(always)]
    fn push_packs(&mut self, mut n_packs: usize) -> ParquetResult<()> {
        let total_values = n_packs * PACK;
        self.values.leave(n_packs)?;
        let mut entries = self.entries();
        let (tier, ascii) = (self.values.tier, self.ascii);
        let mut batch = [const { MaybeUninit::uninit() }; BATCH_PACKS * PACK];
        while n_packs > 0 {
            let chunk = self.values.packs.next_miniblock_chunk(n_packs)?;
            let (_, num_bits, min_delta, packs) = chunk;
            if num_bits == 0 && min_delta == 0 {
                // Constant-length miniblock: validate once in O(1) and blast `[header, 0]` via
                // SIMD without unpacking lengths into the scratch batch.
                let len = self.values.lengths[PACK - 1];
                if len > MAX_VARCHAR_LENGTH {
                    return Err(outside_page());
                }
                let values = packs * PACK;
                let end = (len as usize)
                    .checked_mul(values)
                    .and_then(|sum| self.values.end.checked_add(sum))
                    .filter(|&end| end <= self.values.logical_len)
                    .ok_or_else(outside_page)?;
                let header = ((len << 4) | if ascii || len == 0 { 3 } else { 1 }) as u64;
                // SAFETY: the decode paths reserve the entries upfront.
                unsafe {
                    fill_const_entries(tier, entries, header, values);
                    entries = entries.add(values);
                }
                self.values.end = end;
            } else {
                self.values
                    .read_chunk(chunk, &mut batch, &mut |lengths, _| {
                        // SAFETY: the decode paths reserve the entries upfront.
                        unsafe {
                            let res =
                                emit_varchar_slice_aux_only_entries(tier, lengths, ascii, entries);
                            entries = entries.add(lengths.len());
                            res
                        }
                    })?;
            }
            n_packs -= packs;
        }
        self.add_entries(total_values);
        Ok(())
    }

    #[inline(always)]
    fn write_entries(&mut self, count: usize) -> ParquetResult<()> {
        let entries = self.entries();
        let ascii = self.ascii;
        let (lengths, _) = self.values.take(count)?;
        for (i, &length) in lengths.iter().enumerate() {
            let header = (length << 4) | if ascii || length == 0 { 3 } else { 1 };
            // SAFETY: the decode paths reserve the entries upfront.
            unsafe { entries.add(i).write_unaligned([header as u64, 0]) };
        }
        self.add_entries(count);
        Ok(())
    }

    #[inline(always)]
    fn entries(&mut self) -> *mut [u64; 2] {
        let entries = &mut self.buffers.aux_vec;
        // SAFETY: the end of the entries is in or right behind their memory.
        unsafe { entries.as_mut_ptr().add(entries.len()) }.cast()
    }

    #[inline(always)]
    fn add_entries(&mut self, count: usize) {
        let entries = &mut self.buffers.aux_vec;
        // SAFETY: the decode paths reserved the entries, and the caller wrote them.
        unsafe { entries.set_len(entries.len() + count * AUX_ENTRY_SIZE) };
    }
}

impl Pushable for DeltaLAAuxOnlyDecoder<'_> {
    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        let bytes = count
            .checked_mul(AUX_ENTRY_SIZE)
            .ok_or_else(|| fmt_err!(Layout, "requested reserve size exceeds usize limits"))?;
        make_room(&mut self.buffers.aux_vec, bytes, 1)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        if self.values.index == PACK {
            self.values.load_pack()?;
        }
        self.write_entries(1)
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        self.push_nulls(1)
    }

    #[inline(always)]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        let entries = self.entries();
        let tier = self.values.tier;
        // SAFETY: the decode paths reserve the entries upfront.
        unsafe { fill_null_entries(tier, entries, count) };
        self.add_entries(count);
        Ok(())
    }

    #[inline(always)]
    fn push_slice(&mut self, mut count: usize) -> ParquetResult<()> {
        while count > 0 {
            if self.values.index == PACK {
                if count >= PACK {
                    let n_packs = count / PACK;
                    self.push_packs(n_packs)?;
                    count -= n_packs * PACK;
                    continue;
                }
                self.values.load_pack()?;
            }
            let entries = count.min(PACK - self.values.index);
            self.write_entries(entries)?;
            count -= entries;
        }
        Ok(())
    }

    #[inline]
    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.values.skip(count)
    }

    fn position(&self, read: usize) -> ValuePosition {
        self.values.position(read)
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.values.resume(at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::column_sink::Pushable;
    use crate::parquet_read::ColumnChunkBuffers;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    fn create_test_buffers(allocator: &crate::allocator::QdbAllocator) -> ColumnChunkBuffers {
        ColumnChunkBuffers::new(allocator.clone())
    }

    /// Encode ULEB128
    fn encode_uleb128(mut value: u64, buf: &mut Vec<u8>) {
        loop {
            let mut byte = (value & 0x7F) as u8;
            value >>= 7;
            if value != 0 {
                byte |= 0x80;
            }
            buf.push(byte);
            if value == 0 {
                break;
            }
        }
    }

    /// Encode zigzag LEB128
    fn encode_zigzag_leb128(value: i64, buf: &mut Vec<u8>) {
        let zigzag = ((value << 1) ^ (value >> 63)) as u64;
        encode_uleb128(zigzag, buf);
    }

    /// Bit-pack 32 values at the given bit width, little-endian
    fn bitpack32(values: &[i32], num_bits: u8) -> Vec<u8> {
        assert_eq!(values.len(), 32);
        let total_bytes = 32 * num_bits as usize / 8;
        let mut buf = vec![0u8; total_bytes];
        if num_bits == 0 {
            return buf;
        }
        let mut bit_offset = 0usize;
        for &v in values {
            let v = v as u32;
            for b in 0..num_bits as usize {
                if (v >> b) & 1 == 1 {
                    let byte_idx = bit_offset / 8;
                    let bit_idx = bit_offset % 8;
                    buf[byte_idx] |= 1 << bit_idx;
                }
                bit_offset += 1;
            }
        }
        buf
    }

    /// Encode a DELTA_LENGTH_BYTE_ARRAY page from a list of strings.
    ///
    /// Uses block_size=128, miniblocks_per_block=1 (so miniblock_size=128, 4 packs of 32).
    fn encode_delta_length_byte_array(strings: &[&str]) -> Vec<u8> {
        let lengths: Vec<i32> = strings.iter().map(|s| s.len() as i32).collect();
        let mut buf = Vec::new();

        // Delta-binary-packed header for lengths
        let block_size: u64 = 128;
        let miniblocks_per_block: u64 = 1;
        let value_count = lengths.len() as u64;
        let first_value = if lengths.is_empty() { 0 } else { lengths[0] };

        encode_uleb128(block_size, &mut buf);
        encode_uleb128(miniblocks_per_block, &mut buf);
        encode_uleb128(value_count, &mut buf);
        encode_zigzag_leb128(first_value as i64, &mut buf);

        // Encode remaining values (deltas from previous) in blocks of 128
        if lengths.len() > 1 {
            let deltas: Vec<i32> = lengths.windows(2).map(|w| w[1] - w[0]).collect();

            // Process in blocks of 128 deltas
            let mut i = 0;
            while i < deltas.len() {
                let block_end = (i + 128).min(deltas.len());
                let block_deltas = &deltas[i..block_end];

                let min_delta = *block_deltas.iter().min().unwrap();
                encode_zigzag_leb128(min_delta as i64, &mut buf);

                // Compute relative deltas (delta - min_delta)
                let mut padded = vec![0i32; 128];
                for (j, &d) in block_deltas.iter().enumerate() {
                    padded[j] = d - min_delta;
                }

                // Determine bit width needed for the miniblock (all 128 values)
                let max_val = *padded.iter().max().unwrap() as u32;
                let num_bits = if max_val == 0 {
                    0u8
                } else {
                    32 - max_val.leading_zeros() as u8
                };

                // Bitwidths array (1 byte per miniblock, we have 1 miniblock)
                buf.push(num_bits);

                // Pack 4 groups of 32
                for pack in 0..4 {
                    let start = pack * 32;
                    let pack_data = &padded[start..start + 32];
                    buf.extend_from_slice(&bitpack32(pack_data, num_bits));
                }

                i += 128;
            }
        }

        // Append concatenated string bytes
        for s in strings {
            buf.extend_from_slice(s.as_bytes());
        }

        buf
    }

    /// Encode with raw i32 lengths (for negative length tests).
    fn encode_delta_length_byte_array_raw(lengths: &[i32], string_data: &[u8]) -> Vec<u8> {
        let mut buf = Vec::new();

        let block_size: u64 = 128;
        let miniblocks_per_block: u64 = 1;
        let value_count = lengths.len() as u64;
        let first_value = if lengths.is_empty() { 0 } else { lengths[0] };

        encode_uleb128(block_size, &mut buf);
        encode_uleb128(miniblocks_per_block, &mut buf);
        encode_uleb128(value_count, &mut buf);
        encode_zigzag_leb128(first_value as i64, &mut buf);

        if lengths.len() > 1 {
            let deltas: Vec<i32> = lengths.windows(2).map(|w| w[1] - w[0]).collect();

            let mut i = 0;
            while i < deltas.len() {
                let block_end = (i + 128).min(deltas.len());
                let block_deltas = &deltas[i..block_end];

                let min_delta = *block_deltas.iter().min().unwrap();
                encode_zigzag_leb128(min_delta as i64, &mut buf);

                let mut padded = vec![0i32; 128];
                for (j, &d) in block_deltas.iter().enumerate() {
                    padded[j] = d - min_delta;
                }

                let max_val = *padded.iter().max().unwrap() as u32;
                let num_bits = if max_val == 0 {
                    0u8
                } else {
                    32 - max_val.leading_zeros() as u8
                };

                buf.push(num_bits);
                for pack in 0..4 {
                    let start = pack * 32;
                    buf.extend_from_slice(&bitpack32(&padded[start..start + 32], num_bits));
                }

                i += 128;
            }
        }

        buf.extend_from_slice(string_data);
        buf
    }

    /// Read aux entries as (header_u64, pointer_u64) pairs.
    fn read_aux_entries(buffers: &ColumnChunkBuffers) -> Vec<(u64, u64)> {
        assert_eq!(buffers.aux_vec.len() % 16, 0);
        let count = buffers.aux_vec.len() / 16;
        let mut entries = Vec::with_capacity(count);
        for i in 0..count {
            let offset = i * 16;
            let header =
                u64::from_le_bytes(buffers.aux_vec[offset..offset + 8].try_into().unwrap());
            let pointer =
                u64::from_le_bytes(buffers.aux_vec[offset + 8..offset + 16].try_into().unwrap());
            entries.push((header, pointer));
        }
        entries
    }

    /// Extract string from an aux entry by reading `len` bytes from the pointer.
    unsafe fn read_string_from_aux(header: u64, pointer: u64) -> String {
        let len = (header >> 4) as usize;
        if len == 0 {
            return String::new();
        }
        let ptr = pointer as *const u8;
        let slice = std::slice::from_raw_parts(ptr, len);
        String::from_utf8(slice.to_vec()).unwrap()
    }

    fn is_null_entry(header: u64, pointer: u64) -> bool {
        header == SLICE_NULL_HEADER as u64 && pointer == 0
    }

    // --- Basic push ---

    #[test]
    fn test_push_single_values() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["foo", "bar", "baz"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(3).unwrap();

        decoder.push().unwrap();
        decoder.push().unwrap();
        decoder.push().unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 3);
        unsafe {
            assert_eq!(read_string_from_aux(entries[0].0, entries[0].1), "foo");
            assert_eq!(read_string_from_aux(entries[1].0, entries[1].1), "bar");
            assert_eq!(read_string_from_aux(entries[2].0, entries[2].1), "baz");
        }
        // ASCII flag=3: header = (len << 4) | 3
        assert_eq!(entries[0].0, (3 << 4) | 3);
        assert_eq!(entries[1].0, (3 << 4) | 3);
        assert_eq!(entries[2].0, (3 << 4) | 3);
    }

    // --- push_slice ---

    #[test]
    fn test_push_slice_basic() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let strings = &["hello", "world", "test", "data"];
        let data = encode_delta_length_byte_array(strings);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(4).unwrap();
        decoder.push_slice(4).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 4);
        unsafe {
            assert_eq!(read_string_from_aux(entries[0].0, entries[0].1), "hello");
            assert_eq!(read_string_from_aux(entries[1].0, entries[1].1), "world");
            assert_eq!(read_string_from_aux(entries[2].0, entries[2].1), "test");
            assert_eq!(read_string_from_aux(entries[3].0, entries[3].1), "data");
        }
    }

    #[test]
    fn test_push_slice_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["abc"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.push_slice(0).unwrap();
        assert_eq!(buffers.aux_vec.len(), 0);
    }

    // --- push_null ---

    #[test]
    fn test_push_null() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["abc"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(1).unwrap();
        decoder.push_null().unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 1);
        assert!(is_null_entry(entries[0].0, entries[0].1));
    }

    // --- push_nulls ---

    #[test]
    fn test_push_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["abc"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();
        decoder.push_nulls(5).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 5);
        for e in &entries {
            assert!(is_null_entry(e.0, e.1));
        }
    }

    #[test]
    fn test_push_nulls_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["abc"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.push_nulls(0).unwrap();
        assert_eq!(buffers.aux_vec.len(), 0);
    }

    // --- skip ---

    #[test]
    fn test_skip_then_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["aaa", "bbb", "ccc", "ddd"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(2).unwrap();
        decoder.skip(2).unwrap();
        decoder.push_slice(2).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 2);
        unsafe {
            assert_eq!(read_string_from_aux(entries[0].0, entries[0].1), "ccc");
            assert_eq!(read_string_from_aux(entries[1].0, entries[1].1), "ddd");
        }
    }

    #[test]
    fn test_skip_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["xyz"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(1).unwrap();
        decoder.skip(0).unwrap();
        decoder.push().unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 1);
        unsafe {
            assert_eq!(read_string_from_aux(entries[0].0, entries[0].1), "xyz");
        }
    }

    #[test]
    fn test_skip_all() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["aa", "bb", "cc"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.skip(3).unwrap();
        assert_eq!(buffers.aux_vec.len(), 0);
    }

    // --- Mixed operations ---

    #[test]
    fn test_mixed_push_null_skip() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["aaa", "bbb", "ccc", "ddd", "eee", "fff"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();

        decoder.push().unwrap(); // "aaa"
        decoder.push_null().unwrap(); // null
        decoder.skip(2).unwrap(); // skip "bbb", "ccc"
        decoder.push_slice(2).unwrap(); // "ddd", "eee"
                                        // skip "fff" not consumed

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 4);
        unsafe {
            assert_eq!(read_string_from_aux(entries[0].0, entries[0].1), "aaa");
            assert!(is_null_entry(entries[1].0, entries[1].1));
            assert_eq!(read_string_from_aux(entries[2].0, entries[2].1), "ddd");
            assert_eq!(read_string_from_aux(entries[3].0, entries[3].1), "eee");
        }
    }

    // --- Consistency: push vs push_slice ---

    #[test]
    fn test_push_vs_push_slice_consistency() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let strings: Vec<&str> = vec!["alpha", "beta", "gamma", "delta", "epsilon"];
        let data = encode_delta_length_byte_array(&strings);

        // Method 1: push one-by-one
        let mut buffers1 = create_test_buffers(&allocator);
        {
            let mut decoder =
                DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers1, true).unwrap();
            decoder.reserve(5).unwrap();
            for _ in 0..5 {
                decoder.push().unwrap();
            }
        }

        // Method 2: push_slice all at once
        let mut buffers2 = create_test_buffers(&allocator);
        {
            let mut decoder =
                DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers2, true).unwrap();
            decoder.reserve(5).unwrap();
            decoder.push_slice(5).unwrap();
        }

        let entries1 = read_aux_entries(&buffers1);
        let entries2 = read_aux_entries(&buffers2);
        assert_eq!(entries1.len(), entries2.len());
        for i in 0..entries1.len() {
            assert_eq!(entries1[i].0, entries2[i].0, "header mismatch at {i}");
            unsafe {
                assert_eq!(
                    read_string_from_aux(entries1[i].0, entries1[i].1),
                    read_string_from_aux(entries2[i].0, entries2[i].1),
                    "string mismatch at {i}"
                );
            }
        }
    }

    // --- Empty strings ---

    #[test]
    fn test_empty_strings() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["", "", ""]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(3).unwrap();
        decoder.push_slice(3).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 3);
        for e in &entries {
            // Empty string: len=0, flags=3 -> header = (0 << 4) | 3 = 3
            assert_eq!(e.0, 3);
        }
    }

    // --- UTF-8 flag ---

    #[test]
    fn test_utf8_flag() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["hello", "caf\u{00e9}", "world", "\u{1f600}"]);

        // ascii=false detects per-entry ASCII accurately.
        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, false).unwrap();
        decoder.reserve(4).unwrap();
        decoder.push_slice(4).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries[0].0, (5 << 4) | 3); // ASCII -> flags=3
        assert_eq!(entries[1].0, (5 << 4) | 1); // 2-byte UTF-8 -> flags=1
        assert_eq!(entries[2].0, (5 << 4) | 3); // ASCII -> flags=3
        assert_eq!(entries[3].0, (4 << 4) | 1); // 4-byte UTF-8 -> flags=1
    }

    #[test]
    fn test_utf8_flag_empty_string_still_has_flag_3() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["", "hi", "\u{00e9}"]);

        // ascii=false: empty and ASCII strings get flags=3, non-ASCII gets flags=1.
        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, false).unwrap();
        decoder.reserve(3).unwrap();
        decoder.push_slice(3).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries[0].0, 3); // empty -> flags=3
        assert_eq!(entries[1].0, (2 << 4) | 3); // ASCII -> flags=3
        assert_eq!(entries[2].0, (2 << 4) | 1); // non-ASCII -> flags=1
    }

    #[test]
    fn test_utf8_flag_multi_pack_pure_and_mixed() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // 1. Multi-pack pure ASCII (200 strings across 6+ packs) with ascii=false.
        let pure: Vec<String> = (0..200)
            .map(|i| format!("https://example.com/path/{i}"))
            .collect();
        let pure_refs: Vec<&str> = pure.iter().map(String::as_str).collect();
        let pure_data = encode_delta_length_byte_array(&pure_refs);
        for tier in crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
        {
            let mut buffers = create_test_buffers(&allocator);
            let mut dec = DeltaLAVarcharSliceDecoder::try_new_with_tier(
                &pure_data,
                &mut buffers,
                false,
                tier,
            )
            .unwrap();
            dec.reserve(pure.len()).unwrap();
            dec.push_slice(pure.len()).unwrap();
            let entries = read_aux_entries(&buffers);
            assert_eq!(entries.len(), pure.len());
            for (i, s) in pure.iter().enumerate() {
                assert_eq!(entries[i].0, ((s.len() as u64) << 4) | 3, "pure row {i}");
            }
        }

        // 2. Multi-pack mixed page: ASCII + single non-ASCII at start/middle/end + empty.
        let mixed: Vec<String> = (0..200)
            .map(|i| match i {
                0 => String::new(),
                1 => "\u{00e9}leading".to_string(),
                33 => "middle\u{2603}char".to_string(),
                127 => "trailing\u{1f600}".to_string(),
                199 => "last_row_\u{00ff}".to_string(),
                _ => format!("ascii_item_{i:04}"),
            })
            .collect();
        let mixed_refs: Vec<&str> = mixed.iter().map(String::as_str).collect();
        let mixed_data = encode_delta_length_byte_array(&mixed_refs);
        for tier in crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
        {
            let mut buffers = create_test_buffers(&allocator);
            let mut dec = DeltaLAVarcharSliceDecoder::try_new_with_tier(
                &mixed_data,
                &mut buffers,
                false,
                tier,
            )
            .unwrap();
            dec.reserve(mixed.len()).unwrap();
            dec.push_slice(mixed.len()).unwrap();
            let entries = read_aux_entries(&buffers);
            assert_eq!(entries.len(), mixed.len());
            for (i, s) in mixed.iter().enumerate() {
                let flag = if s.is_ascii() { 3 } else { 1 };
                assert_eq!(
                    entries[i].0,
                    ((s.len() as u64) << 4) | flag,
                    "mixed row {i} ({s:?})"
                );
            }
        }
    }

    // --- Single value ---

    #[test]
    fn test_single_value() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array(&["only"]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(1).unwrap();
        decoder.push().unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 1);
        unsafe {
            assert_eq!(read_string_from_aux(entries[0].0, entries[0].1), "only");
        }
    }

    // --- Large data spanning multiple packs ---

    #[test]
    fn test_large_spanning_multiple_packs() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let strings: Vec<String> = (0..100).map(|i| format!("str{i:03}")).collect();
        let str_refs: Vec<&str> = strings.iter().map(|s| s.as_str()).collect();
        let data = encode_delta_length_byte_array(&str_refs);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(100).unwrap();
        decoder.push_slice(100).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 100);
        for (i, e) in entries.iter().enumerate() {
            let expected = format!("str{i:03}");
            unsafe {
                assert_eq!(read_string_from_aux(e.0, e.1), expected, "mismatch at {i}");
            }
        }
    }

    #[test]
    fn test_push_slice_crossing_pack_boundaries() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let strings: Vec<String> = (0..70).map(|i| format!("v{i:02}")).collect();
        let str_refs: Vec<&str> = strings.iter().map(|s| s.as_str()).collect();
        let data = encode_delta_length_byte_array(&str_refs);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(70).unwrap();

        // Non-aligned chunks: 5, 13, 25, 7, 20 = 70
        decoder.push_slice(5).unwrap();
        decoder.push_slice(13).unwrap();
        decoder.push_slice(25).unwrap();
        decoder.push_slice(7).unwrap();
        decoder.push_slice(20).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 70);
        for (i, e) in entries.iter().enumerate() {
            let expected = format!("v{i:02}");
            unsafe {
                assert_eq!(read_string_from_aux(e.0, e.1), expected, "mismatch at {i}");
            }
        }
    }

    // --- Unhappy paths ---

    #[test]
    fn test_negative_length_error() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        // lengths: [3, -1] -> first=3, delta=-4
        let data = encode_delta_length_byte_array_raw(&[3, -1], b"abc");

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(2).unwrap();
        decoder.push().unwrap(); // first value (3) is OK
        let err = decoder.push().err();
        assert!(err.is_some(), "expected error for negative length");
    }

    #[test]
    fn test_length_exceeds_max_varchar() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let too_long = 1 << 28; // MAX_VARCHAR_LENGTH + 1
        let data = encode_delta_length_byte_array_raw(&[too_long], &[]);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(1).unwrap();
        let err = decoder.push().err();
        assert!(err.is_some(), "expected error for length exceeding max");
    }

    #[test]
    fn test_string_data_beyond_page_boundary() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        // Claim length=10 but only provide 3 bytes of string data
        let data = encode_delta_length_byte_array_raw(&[10], b"abc");

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(1).unwrap();
        let err = decoder.push().err();
        assert!(
            err.is_some(),
            "expected error for data beyond page boundary"
        );
    }

    #[test]
    fn test_skip_beyond_page_boundary() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        // Claim length=10 but only provide 3 bytes
        let data = encode_delta_length_byte_array_raw(&[10], b"abc");

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        let err = decoder.skip(1).err();
        assert!(err.is_some(), "expected error for skip beyond boundary");
    }

    // --- Cross block boundary (>129 values) ---

    #[test]
    fn test_push_slice_crossing_block_boundary() {
        // 150 values: 1 first_value + 128 deltas (block 1) + 21 deltas (block 2)
        // This forces load_pack to fetch a new miniblock from iterator.next_miniblock()
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let strings: Vec<String> = (0..150).map(|i| format!("s{i:03}")).collect();
        let str_refs: Vec<&str> = strings.iter().map(|s| s.as_str()).collect();
        let data = encode_delta_length_byte_array(&str_refs);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(150).unwrap();
        decoder.push_slice(150).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 150);
        for (i, e) in entries.iter().enumerate() {
            let expected = format!("s{i:03}");
            unsafe {
                assert_eq!(read_string_from_aux(e.0, e.1), expected, "mismatch at {i}");
            }
        }
    }

    #[test]
    fn test_push_slice_remainder_after_block_boundary() {
        // Use 140 values: after consuming initial value, 139 deltas.
        // Full packs: 4 packs of 32 = 128, then remaining 11 values need new block.
        // This hits the "Remaining values" path (line ~307-310) where value_index == 32
        // triggers load_pack across a block boundary.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let strings: Vec<String> = (0..140).map(|i| format!("x{i:03}")).collect();
        let str_refs: Vec<&str> = strings.iter().map(|s| s.as_str()).collect();
        let data = encode_delta_length_byte_array(&str_refs);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(140).unwrap();
        // Push in a way that leaves remainder after full packs cross the block boundary
        decoder.push_slice(140).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 140);
        unsafe {
            assert_eq!(read_string_from_aux(entries[0].0, entries[0].1), "x000");
            assert_eq!(read_string_from_aux(entries[139].0, entries[139].1), "x139");
        }
    }

    #[test]
    fn test_push_one_by_one_crossing_block_boundary() {
        // push() one-by-one through 150 values, crossing block boundary
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let strings: Vec<String> = (0..150).map(|i| format!("p{i:03}")).collect();
        let str_refs: Vec<&str> = strings.iter().map(|s| s.as_str()).collect();
        let data = encode_delta_length_byte_array(&str_refs);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(150).unwrap();
        for _ in 0..150 {
            decoder.push().unwrap();
        }

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 150);
        unsafe {
            assert_eq!(read_string_from_aux(entries[0].0, entries[0].1), "p000");
            assert_eq!(read_string_from_aux(entries[149].0, entries[149].1), "p149");
        }
    }

    #[test]
    fn test_skip_crossing_block_boundary() {
        // Skip 135 values (crossing block boundary), then push remaining
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let strings: Vec<String> = (0..150).map(|i| format!("k{i:03}")).collect();
        let str_refs: Vec<&str> = strings.iter().map(|s| s.as_str()).collect();
        let data = encode_delta_length_byte_array(&str_refs);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(15).unwrap();
        decoder.skip(135).unwrap();
        decoder.push_slice(15).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 15);
        for (i, e) in entries.iter().enumerate() {
            let expected = format!("k{:03}", i + 135);
            unsafe {
                assert_eq!(read_string_from_aux(e.0, e.1), expected, "mismatch at {i}");
            }
        }
    }

    #[test]
    fn test_push_slice_small_chunks_crossing_block_boundary() {
        // Push in small chunks (< 32) that cross both pack and block boundaries.
        // This exercises the "Remaining values" tail path repeatedly, including
        // when value_index wraps at 32 forcing load_pack.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let n = 200;
        let strings: Vec<String> = (0..n).map(|i| format!("r{i:03}")).collect();
        let str_refs: Vec<&str> = strings.iter().map(|s| s.as_str()).collect();
        let data = encode_delta_length_byte_array(&str_refs);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(n).unwrap();

        // Push in chunks of 7 to repeatedly cross pack boundaries in the tail
        let mut pushed = 0;
        while pushed < n {
            let chunk = 7.min(n - pushed);
            decoder.push_slice(chunk).unwrap();
            pushed += chunk;
        }

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), n);
        for (i, e) in entries.iter().enumerate() {
            let expected = format!("r{i:03}");
            unsafe {
                assert_eq!(read_string_from_aux(e.0, e.1), expected, "mismatch at {i}");
            }
        }
    }

    #[test]
    fn test_skip_in_chunks_crossing_block_boundary() {
        // Skip in small chunks to hit the skip loop's load_pack at pack boundaries
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let n = 200;
        let strings: Vec<String> = (0..n).map(|i| format!("q{i:03}")).collect();
        let str_refs: Vec<&str> = strings.iter().map(|s| s.as_str()).collect();
        let data = encode_delta_length_byte_array(&str_refs);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();

        // Skip in chunks of 11 to cross pack and block boundaries
        let mut skipped = 0;
        let skip_total = n - 5;
        while skipped < skip_total {
            let chunk = 11.min(skip_total - skipped);
            decoder.skip(chunk).unwrap();
            skipped += chunk;
        }
        decoder.push_slice(5).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 5);
        for (i, e) in entries.iter().enumerate() {
            let expected = format!("q{:03}", i + skip_total);
            unsafe {
                assert_eq!(read_string_from_aux(e.0, e.1), expected, "mismatch at {i}");
            }
        }
    }

    #[test]
    fn test_push_beyond_encoded_values() {
        // Encode 3 empty strings (length 0). The delta encoding pads the miniblock
        // to 128 delta slots, all zero, which are no values of the page: a request
        // for a 4th one fails, however it is made.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let data = encode_delta_length_byte_array(&["", "", ""]);
        type Decoder<'a> = DeltaLAVarcharSliceDecoder<'a>;
        let requests: [fn(&mut Decoder) -> ParquetResult<()>; 4] = [
            |decoder| (0..4).try_for_each(|_| decoder.push()),
            |decoder| decoder.push_slice(4),
            |decoder| decoder.push_slice(130),
            |decoder| decoder.skip(130),
        ];
        for request in requests {
            let mut buffers = create_test_buffers(&allocator);
            let mut decoder = Decoder::try_new(&data, &mut buffers, true).unwrap();
            decoder.reserve(200).unwrap();
            let err = request(&mut decoder).unwrap_err();
            assert!(format!("{err}").contains("not enough values"), "{err}");

            let mut buffers = create_test_buffers(&allocator);
            let mut decoder = Decoder::try_new(&data, &mut buffers, true).unwrap();
            decoder.reserve(3).unwrap();
            decoder.push_slice(3).unwrap();
            assert_eq!(3, read_aux_entries(&buffers).len());
        }
    }

    #[test]
    fn test_skip_error_in_inner_loop() {
        // Construct data where the 2nd value (not first) has a length that causes
        // data to exceed page boundary, triggered during skip's inner for-loop.
        // lengths: [3, 3, 100] with only 6 bytes of string data
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = encode_delta_length_byte_array_raw(&[3, 3, 100], b"abcdef");

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        // Skip all 3: first=3 OK, second=3 OK, third=100 exceeds 6-byte boundary
        let err = decoder.skip(3).err();
        assert!(
            err.is_some(),
            "expected error for skip hitting bad length in inner loop"
        );
    }

    #[test]
    fn test_empty_page_pushes_nulls() {
        // Path 1 (backward compat): an *empty* length buffer, as emitted by the
        // pre-fix integer writer and tolerated here so the varchar decoder shares
        // the same empty-buffer handling. QuestDB's varchar writer never produces
        // this shape (see `test_value_count_zero_header_pushes_nulls` for the real
        // production page); this only proves the empty branch fills nulls.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data: &[u8] = &[];
        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(data, &mut buffers, true).unwrap();
        decoder.reserve(4).unwrap();
        decoder.push_nulls(4).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 4);
        for e in &entries {
            assert!(is_null_entry(e.0, e.1));
        }
    }

    #[test]
    fn test_value_count_zero_header_pushes_nulls() {
        // Path 2 (production): an all-null varchar partition is written by
        // `encode_varchar_delta` as a *self-describing* DELTA_BINARY_PACKED
        // lengths header with value_count=0 (block_size=128, miniblocks=1,
        // first_value=0) -- NOT an empty buffer. Decoding it exercises the
        // normal (non-empty) `MiniblockIterator::try_new` path plus
        // `get_end_pointer` for a zero-value header, then fills nulls.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        // The exact bytes QuestDB's varlen writer emits for zero lengths.
        let mut header = Vec::new();
        parquet2::encoding::delta_bitpacked::encode(std::iter::empty::<i64>(), &mut header);
        assert!(
            !header.is_empty(),
            "a value_count=0 delta header must carry bytes"
        );

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&header, &mut buffers, true).unwrap();
        decoder.reserve(4).unwrap();
        decoder.push_nulls(4).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 4);
        for e in &entries {
            assert!(is_null_entry(e.0, e.1));
        }
    }

    #[test]
    fn test_empty_page_value_request_errors() {
        // Companion to `test_empty_page_pushes_nulls`: an all-null varchar page
        // only fills nulls, but if a value is requested anyway (a corrupt page),
        // the FIRST request fails with "not enough values to iterate" and writes
        // nothing -- no phantom zero-length string is emitted.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // push(): the first value request errors.
        {
            let mut buffers = create_test_buffers(&allocator);
            let err = {
                let mut decoder =
                    DeltaLAVarcharSliceDecoder::try_new(&[], &mut buffers, true).unwrap();
                decoder.reserve(2).unwrap();
                decoder.push().unwrap_err()
            };
            assert!(
                format!("{err}").contains("not enough values to iterate"),
                "got: {err}"
            );
            assert_eq!(
                read_aux_entries(&buffers).len(),
                0,
                "errored push must not write"
            );
        }

        // push_slice(1): same contract via the batched path.
        {
            let mut buffers = create_test_buffers(&allocator);
            let err = {
                let mut decoder =
                    DeltaLAVarcharSliceDecoder::try_new(&[], &mut buffers, true).unwrap();
                decoder.reserve(2).unwrap();
                decoder.push_slice(1).unwrap_err()
            };
            assert!(
                format!("{err}").contains("not enough values to iterate"),
                "got: {err}"
            );
        }
    }

    // --- Bit width overflow ---

    /// Build a malformed DELTA_LENGTH_BYTE_ARRAY page whose first miniblock
    /// declares the given bit width. With `bit_width > 32` this is a foreign /
    /// corrupt page: the i32 length unpacker only handles widths 0..=32.
    ///
    /// Layout: block_size=128, miniblocks_per_block=1, value_count=2,
    /// first_value=0, min_delta=0, bitwidth=`bit_width`, then `128*bit_width/8`
    /// packed bytes. The spec requires block_size to be a multiple of 128, which
    /// MiniblockIterator::try_new now enforces, so this minimal page uses 128 (the
    /// block size is irrelevant to the bit-width guard these tests exercise).
    fn bit_width_page(bit_width: u8) -> Vec<u8> {
        let mut data = vec![0x80u8, 0x01, 0x01, 0x02, 0x00, 0x00, bit_width];
        data.extend(std::iter::repeat_n(0u8, 128 * bit_width as usize / 8));
        data
    }

    #[test]
    fn test_bit_width_exceeds_length_width_push() {
        // A foreign page whose first miniblock declares bitwidth=33 (> 32, the
        // i32 length width). Without a guard, the 2nd push() reaches
        // unpack32(.., 33) and panics via unreachable!, which aborts the JVM
        // over JNI. It must instead surface a clean Layout error.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = bit_width_page(33);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(2).unwrap();
        decoder.push().unwrap(); // first value (0) OK
        let err = decoder.push().err();
        assert!(err.is_some(), "expected Err for bitwidth>32, not a panic");
        assert!(
            format!("{}", err.unwrap()).contains("exceeds 32-bit target width"),
            "wrong error message"
        );
    }

    #[test]
    fn test_bit_width_exceeds_length_width_push_slice() {
        // Same malformed page, exercised through the batched push_slice path,
        // which also routes through load_pack.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = bit_width_page(255);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(2).unwrap();
        let err = decoder.push_slice(2).err();
        assert!(err.is_some(), "expected Err for bitwidth>32, not a panic");
        assert!(
            format!("{}", err.unwrap()).contains("exceeds 32-bit target width"),
            "wrong error message"
        );
    }

    #[test]
    fn test_bit_width_exceeds_length_width_skip() {
        // Same malformed page, exercised through the skip path, which also
        // routes through load_pack once the initial value is consumed.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = bit_width_page(33);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        let err = decoder.skip(2).err();
        assert!(err.is_some(), "expected Err for bitwidth>32, not a panic");
        assert!(
            format!("{}", err.unwrap()).contains("exceeds 32-bit target width"),
            "wrong error message"
        );
    }

    #[test]
    fn test_bit_width_at_limit_is_accepted() {
        // bitwidth=32 is the maximum valid width for i32 lengths and must NOT
        // be rejected by the guard. The packed bytes are all zero, so every
        // decoded delta is min_delta (0): lengths stay 0 and decode cleanly.
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);
        let data = bit_width_page(32);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&data, &mut buffers, true).unwrap();
        decoder.reserve(2).unwrap();
        decoder.push().unwrap();
        decoder.push().unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 2);
        // Both lengths are 0 -> empty-string header (flags=3).
        assert_eq!(entries[0].0, 3);
        assert_eq!(entries[1].0, 3);
    }

    #[test]
    fn skips_of_any_length_between_reads() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let texts: Vec<String> = (0..5_000)
            .map(|i| {
                let len = match i / 300 % 3 {
                    0 => 12,
                    1 => rng.random_range(0..40),
                    _ => rng.random_range(0..3_000),
                };
                format!("{i}-{}", "x".repeat(len))
            })
            .collect();
        let texts: Vec<&str> = texts.iter().map(|text| text.as_str()).collect();
        let page = encode_delta_length_byte_array(&texts);
        let tas = TestAllocatorState::new();
        for _ in 0..100 {
            let mut buffers = create_test_buffers(&tas.allocator());
            let mut decoder =
                DeltaLAVarcharSliceDecoder::try_new(&page, &mut buffers, true).unwrap();
            decoder.reserve(texts.len()).unwrap();
            let mut expected = Vec::new();
            let mut at = 0;
            loop {
                let skipped = [0, 1, 7, 31, 32, 33, 64, 96, 500][rng.random_range(0..9)];
                let read = [1, 1, 2, 31, 32, 33, 70][rng.random_range(0..7)];
                if at + skipped + read > texts.len() {
                    break;
                }
                decoder.skip(skipped).unwrap();
                if read == 1 {
                    decoder.push().unwrap();
                } else {
                    decoder.push_slice(read).unwrap();
                }
                at += skipped + read;
                expected.extend_from_slice(&texts[at - read..at]);
            }
            let actual: Vec<String> = read_aux_entries(&buffers)
                .iter()
                // SAFETY: the entries point into the page
                .map(|&(header, pointer)| unsafe { read_string_from_aux(header, pointer) })
                .collect();
            assert_eq!(expected, actual);
        }
    }

    #[test]
    fn a_skipped_pack_that_leaves_the_page_fails() {
        let mut lengths = vec![1; 100];
        lengths[40] = 1_000;
        let page = encode_delta_length_byte_array_raw(&lengths, &[b'x'; 100]);
        let tas = TestAllocatorState::new();
        let mut buffers = create_test_buffers(&tas.allocator());
        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&page, &mut buffers, true).unwrap();
        // the first value and one pack, then the pack of the bad length and a part of the next one
        decoder.skip(33).unwrap();
        let err = decoder.skip(40).unwrap_err();
        assert!(format!("{err}").contains("beyond page boundary"), "{err}");
    }

    #[test]
    fn skip_packs_rejects_u32_wrap_bypass() {
        // Craft a DELTA_LENGTH_BYTE_ARRAY block where 32 deltas produce four lengths of
        // 0x4000_0000 (each > MAX_VARCHAR_LENGTH) followed by a negative delta back to 0:
        // - final `last` is 0 (small),
        // - u32 sum of the 32 lengths wraps modulo 2^32 to 0,
        // - actual total bytes is 4 GiB >> 16 bytes of payload.
        let mut buf = Vec::new();
        let block_size: u64 = 128;
        let miniblocks_per_block: u64 = 1;
        let value_count: u64 = 65; // first_value + 2 packs of 32
        encode_uleb128(block_size, &mut buf);
        encode_uleb128(miniblocks_per_block, &mut buf);
        encode_uleb128(value_count, &mut buf);
        encode_zigzag_leb128(0, &mut buf); // first_value = 0

        // Delta block: min_delta = -0x4000_0000 so relative deltas fit in 31 bits (0, 0x4000_0000, 0x8000_0000).
        // Wait: use min_delta = -(0x4000_0000_i64) = -1_073_741_824:
        // - delta 0 -> rel = 0x4000_0000
        // - delta +0x4000_0000 -> rel = 0x8000_0000
        // - delta -0x4000_0000 -> rel = 0
        // With pack 0 values:
        //   idx 0: delta +0x4000_0000 -> length = 0x4000_0000
        //   idx 1..=3: delta 0        -> length = 0x4000_0000 (4 * 0x4000_0000 == 0 mod 2^32!)
        //   idx 4: delta -0x4000_0000 -> length = 0
        //   idx 5..32: delta 0        -> length = 0
        let min_delta: i64 = -(0x4000_0000i64);
        encode_zigzag_leb128(min_delta, &mut buf);
        let mut rel_deltas = vec![0x4000_0000i32; 128];
        rel_deltas[0] = 0x8000_0000u32 as i32;
        rel_deltas[4] = 0;
        buf.push(32u8); // 32-bit bitwidth
        for pack in 0..4 {
            let start = pack * 32;
            buf.extend_from_slice(&bitpack32(&rel_deltas[start..start + 32], 32));
        }
        buf.extend_from_slice(&[b'x'; 16]);

        let tas = TestAllocatorState::new();
        let mut buffers = create_test_buffers(&tas.allocator());
        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&buf, &mut buffers, true).unwrap();
        // Skip first value, then skip full pack 0 (32 values) hitting skip_packs.
        decoder.skip(1).unwrap();
        let err = decoder.skip(32).unwrap_err();
        assert!(format!("{err}").contains("beyond page boundary"), "{err}");
    }

    #[test]
    fn reserve_rejects_usize_overflow() {
        let page = encode_delta_length_byte_array_raw(&[3, 4], b"abcdefg");
        let tas = TestAllocatorState::new();
        let mut buffers = create_test_buffers(&tas.allocator());
        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&page, &mut buffers, true).unwrap();
        let err = decoder.reserve(usize::MAX).unwrap_err();
        assert!(
            format!("{err}").contains("usize limits"),
            "unexpected overflow error: {err}"
        );
    }

    #[test]
    fn varchar_slice_simd_matches_scalar_across_batches_and_skips() {
        use crate::kernel::simd::{Isa, Tier};
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let detected = Tier::detect();
        let scalar_tier = Tier::new(Isa::Scalar).unwrap();

        // Case 1: constant lengths (num_bits == 0, min_delta == 0) + arithmetic progression (num_bits == 0, min_delta == 1).
        for (label, lengths) in [
            ("const_zero_len", vec![0i32; 400]),
            ("const_len_7", vec![7i32; 400]),
            ("arith_prog", (0..320i32).collect::<Vec<i32>>()),
            (
                "varied_wide",
                (0..600i32)
                    .map(|i| match i % 11 {
                        0 => 0,
                        1 => 1,
                        2 => 9,
                        3 => 10,
                        4 => 64,
                        _ => (i * 17) % 130,
                    })
                    .collect::<Vec<i32>>(),
            ),
        ] {
            let total_bytes: usize = lengths.iter().map(|&l| l as usize).sum();
            let mut payload = Vec::with_capacity(total_bytes);
            for (i, &len) in lengths.iter().enumerate() {
                for j in 0..len as usize {
                    payload.push(b'a' + ((i + j) % 26) as u8);
                }
            }
            let page = encode_delta_length_byte_array_raw(&lengths, &payload);

            for ascii in [true, false] {
                for &skip_n in &[0usize, 1, 32, 33, 129, 256, 300] {
                    if skip_n >= lengths.len() {
                        continue;
                    }
                    let take_n = lengths.len() - skip_n;
                    let mut buf_scalar = create_test_buffers(&allocator);
                    {
                        let mut dec = DeltaLAVarcharSliceDecoder::try_new_with_tier(
                            &page,
                            &mut buf_scalar,
                            ascii,
                            scalar_tier,
                        )
                        .unwrap();
                        dec.reserve(take_n).unwrap();
                        if skip_n > 0 {
                            dec.skip(skip_n).unwrap();
                        }
                        dec.push_slice(take_n).unwrap();
                    }
                    let mut buf_simd = create_test_buffers(&allocator);
                    {
                        let mut dec = DeltaLAVarcharSliceDecoder::try_new_with_tier(
                            &page,
                            &mut buf_simd,
                            ascii,
                            detected,
                        )
                        .unwrap();
                        dec.reserve(take_n).unwrap();
                        if skip_n > 0 {
                            dec.skip(skip_n).unwrap();
                        }
                        dec.push_slice(take_n).unwrap();
                    }
                    assert_eq!(
                        read_aux_entries(&buf_simd),
                        read_aux_entries(&buf_scalar),
                        "aux mismatch for {label} ascii={ascii} skip={skip_n} tier={detected:?}"
                    );
                }
            }
        }
    }

    /// In `skip_packs` with `num_bits == 0`, an arithmetic series sum
    /// `(first_term + last_term) * n / 2` that exceeds `u64::MAX` / `usize::MAX` (e.g., `2^64`)
    /// must be rejected with `Err(Layout)` instead of wrapping via a truncating `as u64` cast.
    #[test]
    fn test_skip_packs_zero_bit_width_overflow_rejected() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        // Craft a DELTA_LENGTH_BYTE_ARRAY page header with a single constant (num_bits = 0)
        // miniblock of n = 2^37 elements, each of length 2^27 (<= MAX_VARCHAR_LENGTH = 2^28 - 1).
        // Their exact sum is 2^27 * 2^37 = 2^64, which would silently truncate to 0 under `as u64`.
        let block_size: u64 = 1u64 << 37;
        let miniblocks_per_block: u64 = 1;
        let value_count: u64 = block_size + 1;
        let first_value: i64 = 1i64 << 27;
        assert!((first_value as u32) <= MAX_VARCHAR_LENGTH);

        let mut page = Vec::new();
        encode_uleb128(block_size, &mut page);
        encode_uleb128(miniblocks_per_block, &mut page);
        encode_uleb128(value_count, &mut page);
        encode_zigzag_leb128(first_value, &mut page);
        // Block 0: min_delta = 0 (zigzag 0), bit_widths = [0], zero packed data bytes.
        encode_zigzag_leb128(0, &mut page);
        page.push(0u8);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&page, &mut buffers, true).unwrap();
        let err = decoder
            .skip((block_size + 1) as usize)
            .expect_err("2^64 zero-bitwidth skip sum must be rejected, not truncated to 0");
        assert!(
            err.to_string().contains("beyond page boundary"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_skip_packs_zero_bit_width_negative_step_rejected_in_o1() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let block_size: u64 = 1u64 << 37;
        let mut page = Vec::new();
        encode_uleb128(block_size, &mut page);
        encode_uleb128(1, &mut page);
        encode_uleb128(block_size + 1, &mut page);
        encode_zigzag_leb128(0, &mut page); // first_value = 0
        encode_zigzag_leb128(-1, &mut page); // min_delta = -1, goes negative immediately
        page.push(0u8);

        let mut decoder = DeltaLAVarcharSliceDecoder::try_new(&page, &mut buffers, true).unwrap();
        let err = decoder
            .skip((block_size + 1) as usize)
            .expect_err("negative arithmetic progression must be rejected");
        assert!(err.to_string().contains("beyond page boundary"), "{err}");
    }

    #[test]
    fn test_first_value_and_min_delta_wrapping_u32_rejected() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        // first_value = 2^32 would truncate to 0u32 without i32 range check.
        let mut page = Vec::new();
        encode_uleb128(128, &mut page);
        encode_uleb128(1, &mut page);
        encode_uleb128(1, &mut page);
        encode_zigzag_leb128(1i64 << 32, &mut page);
        assert!(DeltaLAVarcharSliceDecoder::try_new(&page, &mut buffers, true).is_err());

        // min_delta = 2^32 would truncate to 0u32 without i32 range check.
        let mut page2 = Vec::new();
        encode_uleb128(128, &mut page2);
        encode_uleb128(1, &mut page2);
        encode_uleb128(2, &mut page2);
        encode_zigzag_leb128(0, &mut page2);
        encode_zigzag_leb128(1i64 << 32, &mut page2);
        page2.push(0u8);
        assert!(DeltaLAVarcharSliceDecoder::try_new(&page2, &mut buffers, true).is_err());
    }

    #[test]
    fn test_delta_length_resume_every_position_and_bad_positions() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Bad ValuePosition bytes past page end and empty page resume.
        let mut buffers = create_test_buffers(&allocator);
        let mut empty = DeltaLAVarcharSliceDecoder::try_new(&[], &mut buffers, true).unwrap();
        assert!(empty
            .resume(ValuePosition { values: 1, offset: 0, last: 0, bytes: 0 })
            .is_err());
        let short = encode_delta_length_byte_array(&["a", "bb"]);
        let mut dec = DeltaLAVarcharSliceDecoder::try_new(&short, &mut buffers, true).unwrap();
        assert!(dec
            .resume(ValuePosition {
                values: 1,
                offset: 0,
                last: 1,
                bytes: short.len() + 1
            })
            .is_err());

        // Resume at every possible value index across block boundaries.
        for count in [1usize, 2, 32, 33, 34, 128, 129, 130, 260] {
            let strings: Vec<String> = (0..count)
                .map(|i| format!("v{i}-{}", "a".repeat(i % 19)))
                .collect();
            let refs: Vec<&str> = strings.iter().map(String::as_str).collect();
            let page = encode_delta_length_byte_array(&refs);
            for read in 0..=count {
                let mut b1 = create_test_buffers(&allocator);
                let mut d1 = DeltaLAVarcharSliceDecoder::try_new(&page, &mut b1, true).unwrap();
                d1.reserve(read).unwrap();
                d1.skip(read / 2).unwrap();
                d1.push_slice(read - read / 2).unwrap();
                let at = d1.position(read);
                assert!(at.values <= read && read - at.values < PACK);

                let mut b2 = create_test_buffers(&allocator);
                let mut d2 = DeltaLAVarcharSliceDecoder::try_new(&page, &mut b2, true).unwrap();
                d2.resume(at).unwrap();
                let rest = count - read;
                d2.reserve(rest).unwrap();
                d2.skip(read - at.values).unwrap();
                d2.push_slice(rest).unwrap();
                let actual: Vec<String> = read_aux_entries(&b2)
                    .iter()
                    // SAFETY: pointers lie inside `page`.
                    .map(|&(h, p)| unsafe { read_string_from_aux(h, p) })
                    .collect();
                assert_eq!(strings[read..], actual, "read={read} count={count}");
            }
        }
    }

    #[test]
    fn test_delta_length_resume_validation_is_located_and_skip_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let short = encode_delta_length_byte_array(&["a", "bb", "ccc"]);

        // Negative at.last, at.last > MAX, and non-pack-aligned at.values are rejected.
        for bad in [
            ValuePosition { values: 1, offset: 0, last: -1, bytes: 0 },
            ValuePosition {
                values: 1,
                offset: 0,
                last: (MAX_VARCHAR_LENGTH as i64) + 1,
                bytes: 0,
            },
            ValuePosition { values: 2, offset: 0, last: 1, bytes: 0 },
        ] {
            let mut buffers = create_test_buffers(&allocator);
            let mut dec = DeltaLAVarcharSliceDecoder::try_new(&short, &mut buffers, true).unwrap();
            assert!(dec.resume(bad).is_err(), "expected error for {bad:?}");
        }

        // Non-empty value_count == 0 and value_count == 1 headers reject out-of-range resume.
        let mut zero_hdr = Vec::new();
        encode_uleb128(128, &mut zero_hdr);
        encode_uleb128(1, &mut zero_hdr);
        encode_uleb128(0, &mut zero_hdr);
        encode_zigzag_leb128(0, &mut zero_hdr);
        let mut buffers = create_test_buffers(&allocator);
        let mut dec = DeltaLAVarcharSliceDecoder::try_new(&zero_hdr, &mut buffers, true).unwrap();
        assert!(dec
            .resume(ValuePosition { values: 1, offset: 0, last: 0, bytes: 0 })
            .is_err());

        let one_val = encode_delta_length_byte_array(&["only"]);
        let mut dec = DeltaLAVarcharSliceDecoder::try_new(&one_val, &mut buffers, true).unwrap();
        assert!(dec
            .resume(ValuePosition { values: 129, offset: 0, last: 4, bytes: 0 })
            .is_err());

        // Construct a 2-block page whose 2nd block is truncated (so locate() would fail):
        // 1) skip(0) on a fresh decoder must succeed without calling locate().
        // 2) resume(bytes: 0) sets is_located = true so data_size() returns data.len() without locate().
        let mut truncated = Vec::new();
        encode_uleb128(128, &mut truncated);
        encode_uleb128(1, &mut truncated);
        encode_uleb128(200, &mut truncated); // claims 2 blocks
        encode_zigzag_leb128(0, &mut truncated);
        encode_zigzag_leb128(0, &mut truncated); // block 0: bitwidth 0
        truncated.push(0);
        // block 1 is missing -> locate() fails with out-of-bounds

        let mut vals =
            DeltaLengthValues::<MAX_VARCHAR_LENGTH>::try_new(&truncated, Tier::detect()).unwrap();
        vals.skip(0).unwrap();
        assert!(!vals.is_located, "skip(0) must not trigger locate()");

        vals.resume(ValuePosition { values: 1, offset: 0, last: 0, bytes: 0 })
            .unwrap();
        assert!(vals.is_located);
        assert_eq!(vals.data_size().unwrap(), truncated.len());
    }

    #[test]
    fn test_delta_length_multi_miniblock_partial_last_block() {
        // 4 miniblocks of 32 values per block = block_size 128.
        // 161 values = 1 first_value + 128 deltas (block 0) + 32 deltas (miniblock 0 of block 1).
        // Trailing 3 empty miniblocks of block 1 have garbage bitwidths [99, 255, 77].
        let mut page = Vec::new();
        encode_uleb128(128, &mut page);
        encode_uleb128(4, &mut page);
        encode_uleb128(161, &mut page);
        encode_zigzag_leb128(2, &mut page); // first length = 2
                                            // Block 0: constant length 2 (min_delta = 0, bitwidths all 0).
        encode_zigzag_leb128(0, &mut page);
        page.extend_from_slice(&[0, 0, 0, 0]);
        // Block 1 (partial): min_delta = 1, miniblock 0 bitwidth 0 (lengths 3, 4, ..., 34),
        // trailing 3 unused miniblocks carry arbitrary non-zero bitwidths.
        encode_zigzag_leb128(1, &mut page);
        page.extend_from_slice(&[0, 99, 255, 77]);

        let expected: Vec<String> = (0..161)
            .map(|i| {
                let len = if i <= 128 { 2 } else { 2 + (i - 128) };
                let ch = (b'a' + (i % 26) as u8) as char;
                ch.to_string().repeat(len)
            })
            .collect();
        for s in &expected {
            page.extend_from_slice(s.as_bytes());
        }

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        for read in [0usize, 1, 33, 128, 129, 130, 160, 161] {
            let mut b1 = create_test_buffers(&allocator);
            let mut d1 = DeltaLAVarcharSliceDecoder::try_new(&page, &mut b1, true).unwrap();
            d1.reserve(read).unwrap();
            d1.push_slice(read).unwrap();
            let at = d1.position(read);

            let mut b2 = create_test_buffers(&allocator);
            let mut d2 = DeltaLAVarcharSliceDecoder::try_new(&page, &mut b2, true).unwrap();
            d2.resume(at).unwrap();
            let rest = 161 - read;
            d2.reserve(rest).unwrap();
            d2.skip(read - at.values).unwrap();
            d2.push_slice(rest).unwrap();
            let actual: Vec<String> = read_aux_entries(&b2)
                .iter()
                // SAFETY: pointers lie inside `page`.
                .map(|&(h, p)| unsafe { read_string_from_aux(h, p) })
                .collect();
            assert_eq!(expected[read..], actual, "read={read}");
        }
    }

    #[test]
    fn test_delta_la_aux_only_all_tiers_partial_prefix_and_validation() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // 600 strings (> 2 full BATCH_PACKS=256 SIMD batches + pack tail + scalar tail) covering
        // empty "", short (<=9B), long (>200B), and multi-byte UTF-8.
        let owned: Vec<String> = (0..600)
            .map(|i| match i % 7 {
                0 => String::new(),
                1 => format!("s{i}"),
                2 => "123456789".to_string(),
                3 => "ééé_🚀".to_string(),
                _ => format!("row_{i}_").repeat(30),
            })
            .collect();
        let refs: Vec<&str> = owned.iter().map(|s| s.as_str()).collect();
        let full_page = encode_delta_length_byte_array(&refs);
        // Find exact end of DELTA_BINARY_PACKED lengths block to construct a truncated prefix-only slice
        // with ZERO string payload bytes present!
        let (iter, _) = MiniblockIterator::<u32>::try_new(&full_page).unwrap();
        let packs = DeltaPacks::new(iter);
        let prefix_len = packs.end_offset().unwrap();
        assert!(
            prefix_len * 10 < full_page.len(),
            "lengths prefix ({prefix_len}) should be < 10% of full page ({})",
            full_page.len()
        );
        let prefix_only = &full_page[..prefix_len];

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for is_ascii in [false, true] {
                // 1) Full-page aux-only decode from prefix_only slice with full_values_len == full_page.len().
                let mut bufs = create_test_buffers(&allocator);
                let mut dec = DeltaLAAuxOnlyDecoder::try_new_with_tier(
                    prefix_only,
                    full_page.len(),
                    &mut bufs,
                    is_ascii,
                    tier,
                )
                .unwrap();
                dec.reserve(owned.len() + 65).unwrap();
                dec.push_nulls(33).unwrap();
                dec.push_slice(owned.len()).unwrap();
                dec.push_nulls(32).unwrap();

                let entries = read_aux_entries(&bufs);
                assert_eq!(entries.len(), owned.len() + 65);
                for &(h, p) in &entries[..33] {
                    assert_eq!(h, SLICE_NULL_HEADER as u64);
                    assert_eq!(p, 0);
                }
                for (i, &(h, p)) in entries[33..33 + owned.len()].iter().enumerate() {
                    let expected_len = owned[i].len() as u64;
                    let expected_flags = if is_ascii || expected_len == 0 {
                        3u64
                    } else {
                        1u64
                    };
                    assert_eq!(
                        h,
                        (expected_len << 4) | expected_flags,
                        "row={i} tier={tier:?}"
                    );
                    assert_eq!(p, 0, "aux-only entry pointer must be 0");
                }
                for &(h, p) in &entries[33 + owned.len()..] {
                    assert_eq!(h, SLICE_NULL_HEADER as u64);
                    assert_eq!(p, 0);
                }
                assert!(bufs.data_vec.is_empty());

                // 2) Position/resume + skip across SIMD packs on prefix_only slice.
                for split in [0usize, 1, 31, 32, 33, 256, 257, 513, 599] {
                    let mut b1 = create_test_buffers(&allocator);
                    let mut d1 = DeltaLAAuxOnlyDecoder::try_new_with_tier(
                        prefix_only,
                        full_page.len(),
                        &mut b1,
                        is_ascii,
                        tier,
                    )
                    .unwrap();
                    d1.reserve(split).unwrap();
                    d1.push_slice(split).unwrap();
                    let pos = d1.position(split);

                    let mut b2 = create_test_buffers(&allocator);
                    let mut d2 = DeltaLAAuxOnlyDecoder::try_new_with_tier(
                        prefix_only,
                        full_page.len(),
                        &mut b2,
                        is_ascii,
                        tier,
                    )
                    .unwrap();
                    d2.resume(pos).unwrap();
                    let rest = owned.len() - split;
                    d2.reserve(rest).unwrap();
                    d2.skip(split - pos.values).unwrap();
                    d2.push_slice(rest).unwrap();
                    let rest_entries = read_aux_entries(&b2);
                    assert_eq!(rest_entries.len(), rest);
                    for (j, &(h, p)) in rest_entries.iter().enumerate() {
                        let expected_len = owned[split + j].len() as u64;
                        let expected_flags = if is_ascii || expected_len == 0 {
                            3u64
                        } else {
                            1u64
                        };
                        assert_eq!(h, (expected_len << 4) | expected_flags);
                        assert_eq!(p, 0);
                    }
                }
            }
        }

        // 3) Hostile validation: cumulative string length sum exceeding `full_values_len` must fail cleanly!
        let mut bad_bufs = create_test_buffers(&allocator);
        let mut bad_dec =
            DeltaLAAuxOnlyDecoder::try_new(prefix_only, full_page.len() - 1, &mut bad_bufs, true)
                .unwrap();
        bad_dec.reserve(owned.len()).unwrap();
        assert!(
            bad_dec.push_slice(owned.len()).is_err(),
            "lengths sum exceeding full_values_len must fail"
        );
    }

    #[test]
    fn test_delta_la_aux_only_constant_length_miniblocks_huge_truncated_and_oom() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // 1) Constant-length miniblocks (num_bits == 0, min_delta == 0) across empty "", short
        //    ASCII, and multi-byte UTF-8 payloads, plus mixed constant + variable miniblocks.
        let cases: Vec<(&str, Vec<String>)> = vec![
            ("all_empty", vec![String::new(); 400]),
            (
                "const_uuid_36b",
                vec!["550e8400-e29b-41d4-a716-446655440000".to_string(); 400],
            ),
            (
                "const_utf8_multibyte",
                vec!["é🚀_αβγ_12345".to_string(); 400],
            ),
            (
                "mixed_const_and_var",
                (0..520)
                    .map(|i| {
                        if i < 160 {
                            "fixed_16_bytes!!".to_string()
                        } else if i < 320 {
                            format!("var_len_{i}_").repeat((i % 7) + 1)
                        } else {
                            String::new()
                        }
                    })
                    .collect(),
            ),
        ];

        for (label, owned) in &cases {
            let refs: Vec<&str> = owned.iter().map(|s| s.as_str()).collect();
            let full_page = encode_delta_length_byte_array(&refs);
            let (iter, _) = MiniblockIterator::<u32>::try_new(&full_page).unwrap();
            let prefix_len = DeltaPacks::new(iter).end_offset().unwrap();
            let prefix_only = &full_page[..prefix_len];

            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                for is_ascii in [false, true] {
                    // Parity between full decode and aux-only decode (prefix-only slice).
                    let mut full_bufs = create_test_buffers(&allocator);
                    let mut full_dec = DeltaLAVarcharSliceDecoder::try_new_with_tier(
                        &full_page,
                        &mut full_bufs,
                        is_ascii,
                        tier,
                    )
                    .unwrap();
                    full_dec.reserve(owned.len() + 37).unwrap();
                    full_dec.push_nulls(19).unwrap();
                    full_dec.push_slice(owned.len()).unwrap();
                    full_dec.push_nulls(18).unwrap();

                    let mut aux_bufs = create_test_buffers(&allocator);
                    let mut aux_dec = DeltaLAAuxOnlyDecoder::try_new_with_tier(
                        prefix_only,
                        full_page.len(),
                        &mut aux_bufs,
                        is_ascii,
                        tier,
                    )
                    .unwrap();
                    aux_dec.reserve(owned.len() + 37).unwrap();
                    aux_dec.push_nulls(19).unwrap();
                    aux_dec.push_slice(owned.len()).unwrap();
                    aux_dec.push_nulls(18).unwrap();

                    let full_entries = read_aux_entries(&full_bufs);
                    let aux_entries = read_aux_entries(&aux_bufs);
                    assert_eq!(full_entries.len(), aux_entries.len(), "{label} {tier:?}");
                    for (idx, (&(fh, _), &(ah, ap))) in
                        full_entries.iter().zip(aux_entries.iter()).enumerate()
                    {
                        assert_eq!(ap, 0, "{label} row={idx}");
                        if fh == SLICE_NULL_HEADER as u64 {
                            assert_eq!(ah, SLICE_NULL_HEADER as u64, "{label} row={idx}");
                        } else {
                            // Byte length in upper 28 bits always matches exactly.
                            assert_eq!(ah >> 4, fh >> 4, "{label} row={idx}");
                            let expected_len = (ah >> 4) as usize;
                            let expected_flags = if is_ascii || expected_len == 0 {
                                3u64
                            } else {
                                1u64
                            };
                            assert_eq!(ah & 0xF, expected_flags, "{label} row={idx}");
                        }
                    }

                    // Resume/skip across constant-length miniblock boundaries.
                    for split in [1usize, 32, 33, 128, 129, 256, 399] {
                        if split >= owned.len() {
                            continue;
                        }
                        let mut b1 = create_test_buffers(&allocator);
                        let mut d1 = DeltaLAAuxOnlyDecoder::try_new_with_tier(
                            prefix_only,
                            full_page.len(),
                            &mut b1,
                            is_ascii,
                            tier,
                        )
                        .unwrap();
                        d1.reserve(split).unwrap();
                        d1.push_slice(split).unwrap();
                        let pos = d1.position(split);

                        let mut b2 = create_test_buffers(&allocator);
                        let mut d2 = DeltaLAAuxOnlyDecoder::try_new_with_tier(
                            prefix_only,
                            full_page.len(),
                            &mut b2,
                            is_ascii,
                            tier,
                        )
                        .unwrap();
                        d2.resume(pos).unwrap();
                        let rest = owned.len() - split;
                        d2.reserve(rest).unwrap();
                        d2.skip(split - pos.values).unwrap();
                        d2.push_slice(rest).unwrap();
                        let got = read_aux_entries(&b2);
                        assert_eq!(got.len(), rest);
                        for (j, &(h, p)) in got.iter().enumerate() {
                            assert_eq!(h >> 4, owned[split + j].len() as u64);
                            assert_eq!(p, 0);
                        }
                    }
                }
            }
        }

        // 2) Huge valid lengths (64 KiB each x 160 values = 10 MiB logical payload) decoded from
        //    only the ~10-byte lengths prefix without allocating or touching 10 MiB of string bytes.
        let huge_lengths = vec![65_536i32; 160];
        let huge_prefix = encode_delta_length_byte_array_raw(&huge_lengths, &[]);
        let huge_logical_len = huge_prefix.len() + 160 * 65_536;
        let mut huge_bufs = create_test_buffers(&allocator);
        let mut huge_dec =
            DeltaLAAuxOnlyDecoder::try_new(&huge_prefix, huge_logical_len, &mut huge_bufs, true)
                .unwrap();
        huge_dec.reserve(160).unwrap();
        huge_dec.push_slice(160).unwrap();
        let huge_entries = read_aux_entries(&huge_bufs);
        assert_eq!(huge_entries.len(), 160);
        for &(h, p) in &huge_entries {
            assert_eq!(h, ((65_536u64) << 4) | 3);
            assert_eq!(p, 0);
        }

        // 3) Hostile constant-length miniblocks: sum exceeding `full_values_len`, and length > MAX.
        let mut over_bufs = create_test_buffers(&allocator);
        let mut over_dec = DeltaLAAuxOnlyDecoder::try_new(
            &huge_prefix,
            huge_logical_len - 1,
            &mut over_bufs,
            true,
        )
        .unwrap();
        over_dec.reserve(160).unwrap();
        assert!(over_dec.push_slice(160).is_err());

        let too_big_lengths = vec![(MAX_VARCHAR_LENGTH + 1) as i32; 64];
        let too_big_prefix = encode_delta_length_byte_array_raw(&too_big_lengths, &[]);
        let mut tb_bufs = create_test_buffers(&allocator);
        let mut tb_dec =
            DeltaLAAuxOnlyDecoder::try_new(&too_big_prefix, usize::MAX / 2, &mut tb_bufs, true)
                .unwrap();
        tb_dec.reserve(64).unwrap();
        assert!(tb_dec.push_slice(64).is_err());

        // 4) Truncated lengths prefix fails cleanly.
        for trunc in 1..huge_prefix.len() {
            let mut tr_bufs = create_test_buffers(&allocator);
            if let Ok(mut tr_dec) = DeltaLAAuxOnlyDecoder::try_new(
                &huge_prefix[..trunc],
                huge_logical_len,
                &mut tr_bufs,
                true,
            ) {
                tr_dec.reserve(160).unwrap();
                assert!(tr_dec.push_slice(160).is_err(), "trunc={trunc}");
            }
        }

        // 5) OOM under `TestAllocatorState::with_memory_tracker()`: zero leaks.
        drop(huge_bufs);
        drop(over_bufs);
        drop(tb_bufs);
        drop(allocator);
        assert_eq!(tas.rss_mem_used(), 0);

        let oom_tas = TestAllocatorState::new().with_memory_tracker();
        oom_tas.set_mem_rss_limit(128);
        let oom_alloc = oom_tas.allocator();
        let mut oom_bufs = create_test_buffers(&oom_alloc);
        let mut oom_dec =
            DeltaLAAuxOnlyDecoder::try_new(&huge_prefix, huge_logical_len, &mut oom_bufs, true)
                .unwrap();
        assert!(oom_dec.reserve(160).is_err());
        drop(oom_bufs);
        drop(oom_alloc);
        assert_eq!(oom_tas.rss_mem_used(), 0);
    }

    #[test]
    #[ignore = "microbenchmark: run with --release -- --ignored --nocapture"]
    fn bench_delta_la_full_vs_aux_only() {
        use std::hint::black_box;
        use std::time::Instant;

        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let rows = 100_000usize;
        let iters = 50usize;

        let var_strings: Vec<String> = (0..rows)
            .map(|i| {
                format!(
                    "https://example.com/path/segment/{i:06}/{}",
                    "x".repeat(64 + (i % 96))
                )
            })
            .collect();
        let var_refs: Vec<&str> = var_strings.iter().map(|s| s.as_str()).collect();
        let var_page = encode_delta_length_byte_array(&var_refs);
        let (iter, _) = MiniblockIterator::<u32>::try_new(&var_page).unwrap();
        let var_prefix_len = DeltaPacks::new(iter).end_offset().unwrap();

        let const_strings: Vec<String> =
            vec!["550e8400-e29b-41d4-a716-446655440000".to_string(); rows];
        let const_refs: Vec<&str> = const_strings.iter().map(|s| s.as_str()).collect();
        let const_page = encode_delta_length_byte_array(&const_refs);
        let (iter_c, _) = MiniblockIterator::<u32>::try_new(&const_page).unwrap();
        let const_prefix_len = DeltaPacks::new(iter_c).end_offset().unwrap();

        let mut bufs = create_test_buffers(&allocator);

        let t0 = Instant::now();
        for _ in 0..iters {
            bufs.reset();
            let mut dec =
                DeltaLAVarcharSliceDecoder::try_new(black_box(&var_page), &mut bufs, false)
                    .unwrap();
            dec.reserve(rows).unwrap();
            dec.push_slice(rows).unwrap();
            black_box(bufs.aux_vec.len());
        }
        let full_var_us = t0.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64;

        let t1 = Instant::now();
        for _ in 0..iters {
            bufs.reset();
            let mut dec = DeltaLAAuxOnlyDecoder::try_new(
                black_box(&var_page[..var_prefix_len]),
                var_page.len(),
                &mut bufs,
                false,
            )
            .unwrap();
            dec.reserve(rows).unwrap();
            dec.push_slice(rows).unwrap();
            black_box(bufs.aux_vec.len());
        }
        let aux_var_us = t1.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64;

        let t2 = Instant::now();
        for _ in 0..iters {
            bufs.reset();
            let mut dec = DeltaLAAuxOnlyDecoder::try_new(
                black_box(&const_page[..const_prefix_len]),
                const_page.len(),
                &mut bufs,
                true,
            )
            .unwrap();
            dec.reserve(rows).unwrap();
            dec.push_slice(rows).unwrap();
            black_box(bufs.aux_vec.len());
        }
        let aux_const_us = t2.elapsed().as_secs_f64() * 1_000_000.0 / iters as f64;

        eprintln!(
            "DELTA_LENGTH_BYTE_ARRAY ({rows} rows, var page = {:.2} MiB, lengths prefix = {:.1} KiB):",
            var_page.len() as f64 / (1024.0 * 1024.0),
            var_prefix_len as f64 / 1024.0
        );
        eprintln!("  Full decode (non-ASCII UTF-8 scan):  {full_var_us:.1} us");
        eprintln!(
            "  Aux-only variable-len (prefix only): {aux_var_us:.1} us ({:.2}x)",
            full_var_us / aux_var_us
        );
        eprintln!(
            "  Aux-only constant-len (SIMD fill):   {aux_const_us:.1} us ({:.2}x)",
            full_var_us / aux_const_us
        );
    }

    /// Encodes `strings` as `DELTA_LENGTH_BYTE_ARRAY` with configurable `miniblocks_per_block`
    /// (e.g. `4` for foreign Parquet writers with 32-value miniblocks inside 128-value blocks).
    fn encode_dlba_with_miniblocks(strings: &[&str], miniblocks_per_block: u64) -> Vec<u8> {
        let block_size: u64 = 128;
        let mb_values = (block_size / miniblocks_per_block) as usize;
        assert!(mb_values.is_multiple_of(32));
        let lengths: Vec<i32> = strings.iter().map(|s| s.len() as i32).collect();
        let mut buf = Vec::new();
        encode_uleb128(block_size, &mut buf);
        encode_uleb128(miniblocks_per_block, &mut buf);
        encode_uleb128(lengths.len() as u64, &mut buf);
        encode_zigzag_leb128(lengths.first().copied().unwrap_or(0) as i64, &mut buf);
        if lengths.len() > 1 {
            let deltas: Vec<i32> = lengths.windows(2).map(|w| w[1] - w[0]).collect();
            let mut i = 0;
            while i < deltas.len() {
                let block_end = (i + block_size as usize).min(deltas.len());
                let block_deltas = &deltas[i..block_end];
                let min_delta = *block_deltas.iter().min().unwrap();
                encode_zigzag_leb128(min_delta as i64, &mut buf);
                let mut padded = vec![0i32; block_size as usize];
                for (j, &d) in block_deltas.iter().enumerate() {
                    padded[j] = d - min_delta;
                }
                let mut bitwidths = Vec::with_capacity(miniblocks_per_block as usize);
                for mb in 0..miniblocks_per_block as usize {
                    let slice = &padded[mb * mb_values..(mb + 1) * mb_values];
                    let max_val = *slice.iter().max().unwrap() as u32;
                    let bits = if max_val == 0 {
                        0u8
                    } else {
                        32 - max_val.leading_zeros() as u8
                    };
                    bitwidths.push(bits);
                }
                buf.extend_from_slice(&bitwidths);
                for (mb, &bits) in bitwidths.iter().enumerate() {
                    let mb_start = mb * mb_values;
                    if i + mb_start >= deltas.len() {
                        break;
                    }
                    for pack in 0..(mb_values / 32) {
                        let start = mb_start + pack * 32;
                        buf.extend_from_slice(&bitpack32(&padded[start..start + 32], bits));
                    }
                }
                i += block_size as usize;
            }
        }
        for s in strings {
            buf.extend_from_slice(s.as_bytes());
        }
        buf
    }

    #[test]
    fn locate_validated_and_locate_byte_offset_pack_boundaries_and_corrupt() {
        let tier = Tier::detect();
        // Empty page (value_count = 0).
        let empty = encode_delta_length_byte_array(&[]);
        let mut dv = DeltaLengthValues::<{ i32::MAX as u32 }>::try_new(&empty, tier).unwrap();
        assert_eq!(dv.total_values(), 0);
        assert_eq!(dv.locate_validated().unwrap(), empty.len());
        let mut cur = 0;
        assert_eq!(dv.locate_byte_offset(0, &mut cur, 0).unwrap(), None);

        // Test every critical pack/block boundary under both QuestDB (1 miniblock/block) and
        // foreign (4 miniblocks/block) DLBA layouts, plus constant-length (num_bits == 0) runs.
        for miniblocks in [1u64, 4u64] {
            for is_const_len in [false, true] {
                for &n in &[1usize, 2, 31, 32, 33, 34, 63, 64, 65, 128, 129, 130, 260] {
                    let owned: Vec<String> = (0..n)
                        .map(|i| {
                            if is_const_len {
                                format!("{i:05}")
                            } else if i % 11 == 0 {
                                String::new()
                            } else {
                                format!("v{i}_{}", "a".repeat((i * 7) % 19))
                            }
                        })
                        .collect();
                    let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
                    let buf = encode_dlba_with_miniblocks(&refs, miniblocks);

                    let mut expected_spans = Vec::with_capacity(n);
                    let payload_start = {
                        let mut probe =
                            DeltaLengthValues::<{ i32::MAX as u32 }>::try_new(&buf, tier).unwrap();
                        assert_eq!(probe.total_values(), n);
                        probe.locate_validated().unwrap()
                    };
                    let mut off = payload_start;
                    for s in &owned {
                        let end = off + s.len();
                        assert_eq!(&buf[off..end], s.as_bytes());
                        expected_spans.push((off, end));
                        off = end;
                    }
                    assert_eq!(off, buf.len());

                    // Sweep multiple val_lo and val_hi slices across pack boundaries.
                    let val_los: Vec<usize> = [0, 1, 31, 32, 33, 34, 64, 65]
                        .into_iter()
                        .filter(|&lo| lo < n)
                        .collect();
                    for val_lo in val_los {
                        for val_hi in [n, (val_lo + 1).min(n), (val_lo + 33).min(n)] {
                            let mut dv =
                                DeltaLengthValues::<{ i32::MAX as u32 }>::try_new(&buf, tier)
                                    .unwrap();
                            let start = dv.locate_validated().unwrap();
                            assert_eq!(start, payload_start);
                            if val_lo > 0 {
                                dv.skip(val_lo).unwrap();
                            }
                            assert_eq!(
                                dv.current_byte_offset(),
                                expected_spans[val_lo].0,
                                "mb={miniblocks} const={is_const_len} n={n} val_lo={val_lo}"
                            );
                            // Probe non-empty values inside [val_lo, val_hi) at both start and end-1.
                            for use_last_byte in [false, true] {
                                let mut dv2 =
                                    DeltaLengthValues::<{ i32::MAX as u32 }>::try_new(&buf, tier)
                                        .unwrap();
                                dv2.locate_validated().unwrap();
                                if val_lo > 0 {
                                    dv2.skip(val_lo).unwrap();
                                }
                                let mut cur = val_lo;
                                let mut stride = 1usize;
                                let mut v = val_lo;
                                while v < val_hi {
                                    let (s, e) = expected_spans[v];
                                    if s < e {
                                        let probe_off = if use_last_byte { e - 1 } else { s };
                                        let found = dv2
                                            .locate_byte_offset(probe_off, &mut cur, val_hi)
                                            .unwrap();
                                        assert_eq!(
                                            found,
                                            Some((v, s, e)),
                                            "mb={miniblocks} const={is_const_len} n={n} slice={val_lo}..{val_hi} v={v}"
                                        );
                                        assert_eq!(cur, v + 1);
                                    }
                                    v += stride;
                                    stride = (stride % 37) + 1;
                                }
                                // A byte offset past val_hi must cleanly return Ok(None).
                                let past = expected_spans[val_hi - 1].1;
                                assert_eq!(
                                    dv2.locate_byte_offset(past, &mut cur, val_hi).unwrap(),
                                    None
                                );
                            }
                        }
                    }
                }
            }
        }

        // Corrupt / hostile DLBA buffers: truncated packed miniblocks, invalid bitwidth (> 32),
        // truncated payload, negative length.
        let sample_owned: Vec<String> = (0..40).map(|i| "x".repeat((i * 5) % 17 + 1)).collect();
        let sample_refs: Vec<&str> = sample_owned.iter().map(String::as_str).collect();
        let good = encode_delta_length_byte_array(&sample_refs);
        let good_payload_start = {
            let mut dv = DeltaLengthValues::<{ i32::MAX as u32 }>::try_new(&good, tier).unwrap();
            dv.locate_validated().unwrap()
        };
        // Truncate anywhere inside the packed miniblock lengths section -> try_new or
        // locate_validated must fail cleanly.
        for cut in 5..good_payload_start {
            if let Ok(mut dv) =
                DeltaLengthValues::<{ i32::MAX as u32 }>::try_new(&good[..cut], tier)
            {
                assert!(dv.locate_validated().is_err(), "cut={cut}");
            }
        }
        // Invalid bitwidth byte (> 32) in the first block's bitwidths array -> locate_validated fails.
        let mut bad_bw = good.clone();
        // Header: block_size(2) + miniblocks(1) + count(1) + first_val(1) + min_delta(1) = 6 -> bitwidth at [6]
        bad_bw[6] = 33;
        let mut dv = DeltaLengthValues::<{ i32::MAX as u32 }>::try_new(&bad_bw, tier).unwrap();
        assert!(dv.locate_validated().is_err());
        // Corrupt length exceeding page size.
        let bad_len = encode_delta_length_byte_array_raw(&[100, 100, 100], b"short");
        let mut dv = DeltaLengthValues::<{ i32::MAX as u32 }>::try_new(&bad_len, tier).unwrap();
        let start = dv.locate_validated().unwrap();
        let mut cur = 0;
        assert!(dv.locate_byte_offset(start, &mut cur, 3).is_err());

        // Negative length (> MAX).
        let neg_len = encode_delta_length_byte_array_raw(&[5, -1, 5], b"1234567890");
        let mut dv = DeltaLengthValues::<{ i32::MAX as u32 }>::try_new(&neg_len, tier).unwrap();
        let start = dv.locate_validated().unwrap();
        let mut cur = 0;
        assert!(dv.locate_byte_offset(start + 6, &mut cur, 3).is_err());
    }
}
