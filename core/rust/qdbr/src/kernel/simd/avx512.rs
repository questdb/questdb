/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! The AVX-512 tier: 8 words per register, compares into mask registers,
//! and `vpcompressd` for [`Simd::write_rows`]. [`run`] is the
//! `#[target_feature]` entry point that [`super::dispatch`] calls once it
//! holds a [`super::Tier`] of AVX-512.
//!
//! Every `unsafe` block below calls AVX-512 intrinsics, which an [`Avx512`]
//! token proves the CPU runs (only [`run`] makes one); its loads and stores
//! go through pointers to arrays at least as large as the access, as each
//! block states.

use super::{
    booleans, is_non_decreasing_i64_scalar, number_beside, KeyRange, Simd, SimdTask, Words, CHUNK,
};
use crate::kernel::hash::{WORD_M0, WORD_M1, WORD_M2, WORD_M3, WORD_S0, WORD_S1};
use std::arch::asm;
use std::arch::x86_64::*;
use std::mem::transmute_copy;
use std::ops::Sub;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdInt;
use std::simd::{
    f32x16, f64x8, i16x32, i32x16, i64x8, mask32x16, mask64x8, u8x16, u8x32, u8x64, Mask,
    MaskElement, Simd as StdSimd,
};

#[derive(Clone, Copy)]
pub struct Avx512(());

/// Runs `task` with AVX-512 code.
///
/// # Safety
///
/// The CPU supports AVX-512 F, BW, VL and DQ, FMA, POPCNT, BMI1 and BMI2.
#[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq,fma,popcnt,bmi1,bmi2")]
pub unsafe fn run<T: SimdTask>(task: T) -> T::Output {
    task.run(Avx512(()))
}

/// Runs `task` out of line with AVX-512 code so repeated callers share one compiled copy.
///
/// # Safety
///
/// The CPU supports AVX-512 F, BW, VL and DQ, FMA, POPCNT, BMI1 and BMI2.
#[target_feature(enable = "avx512f,avx512bw,avx512vl,avx512dq,fma,popcnt,bmi1,bmi2")]
#[inline(never)]
unsafe fn call_out_of_line<T: SimdTask>(task: T) -> T::Output {
    task.run(Avx512(()))
}

/// Row offsets 0..16 of a 16-row group.
static IOTA: [i32; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];

/// The classes of `vfpclass` that are infinite or NaN: quiet NaN, both infinities, signaling
/// NaN.
const NONFINITE: i32 = 0x99;

impl Simd for Avx512 {
    const REGISTER_BYTES: usize = 32 * 64;
    const HAS_FMA: bool = true;
    const COMPARES_WORDS: bool = true;
    const HAS_I64_ORDER: bool = true;
    const HAS_SHUFFLE: bool = true;
    const HAS_LONG_CONVERSIONS: bool = true;

    #[inline(always)]
    fn call<T: SimdTask>(self, task: T) -> T::Output {
        // SAFETY: `run` constructs `Avx512` only after CPU feature detection proves AVX-512 support.
        unsafe { call_out_of_line(task) }
    }

    #[inline(always)]
    fn hash_words(self, words: &Words, hashes: &mut [u64; CHUNK], len: usize) {
        let (sources, _) = words.0.as_chunks::<8>();
        let (targets, _) = hashes.as_chunks_mut::<8>();
        // SAFETY: `src` and `dst` hold 8 words each.
        unsafe {
            let s0 = _mm512_set1_epi64(WORD_S0 as i64);
            let s1 = _mm512_set1_epi64(WORD_S1 as i64);
            let m0 = _mm512_set1_epi64(WORD_M0 as i64);
            let m1 = _mm512_set1_epi64(WORD_M1 as i64);
            let m2 = _mm512_set1_epi64(WORD_M2 as i64);
            let m3 = _mm512_set1_epi64(WORD_M3 as i64);
            for (src, dst) in sources.iter().zip(targets).take(len.div_ceil(8)) {
                let k = _mm512_loadu_si512(src.as_ptr() as *const __m512i);
                // `_mm512_mul_epu32` multiplies the low halves of the 64-bit
                // lanes, so the seeds need no masking.
                let a = _mm512_mul_epu32(_mm512_xor_si512(k, s0), m0);
                let b = _mm512_mul_epu32(_mm512_xor_si512(_mm512_srli_epi64::<32>(k), s1), m1);
                let x = _mm512_xor_si512(a, _mm512_rol_epi64::<32>(b));
                let x = _mm512_xor_si512(x, _mm512_srli_epi64::<32>(x));
                let c = _mm512_mul_epu32(x, m2);
                let d = _mm512_mul_epu32(_mm512_srli_epi64::<32>(x), m3);
                let y = _mm512_xor_si512(c, _mm512_rol_epi64::<32>(d));
                let h = _mm512_xor_si512(y, _mm512_slli_epi64::<32>(y));
                _mm512_storeu_si512(dst.as_mut_ptr() as *mut __m512i, h);
            }
        }
    }

    #[inline(always)]
    fn fold_range(self, words: &Words, len: usize, sentinel: i64, range: &mut KeyRange) {
        let (octets, _) = words.0.as_chunks::<8>();
        // SAFETY: each `octet` holds 8 words.
        unsafe {
            let sentinels = _mm512_set1_epi64(sentinel);
            let mut min = _mm512_set1_epi64(range.min);
            let mut max = _mm512_set1_epi64(range.max);
            let mut seen: __mmask8 = 0;
            for octet in octets.iter().take(len.div_ceil(8)) {
                let v = _mm512_loadu_si512(octet.as_ptr() as *const __m512i);
                let is_sentinel = _mm512_cmpeq_epi64_mask(v, sentinels);
                seen |= is_sentinel;
                min = _mm512_mask_min_epi64(min, !is_sentinel, min, v);
                max = _mm512_mask_max_epi64(max, !is_sentinel, max, v);
            }
            range.min = _mm512_reduce_min_epi64(min);
            range.max = _mm512_reduce_max_epi64(max);
            range.has_sentinel |= seen != 0;
        }
    }

    #[inline(always)]
    fn number_of_u64(self, line: &[u32; 16], word: u64) -> u32 {
        // SAFETY: `line` holds 64 bytes.
        let equal = unsafe {
            let v = _mm512_loadu_si512(line.as_ptr() as *const __m512i);
            _mm512_cmpeq_epi64_mask(v, _mm512_set1_epi64(word as i64))
        };
        // the lanes from 5 on hold numbers
        let at = 10 + (equal as u32 | 1 << 5).trailing_zeros() as usize;
        // SAFETY: a line has 16 numbers and words of 4 bytes, and `at` is at most 15.
        unsafe { *line.get_unchecked(at) }
    }

    #[inline(always)]
    fn number_of_u32(self, line: &[u32; 16], word: u32) -> u32 {
        // SAFETY: `line` holds 32 bytes and more.
        let equal = unsafe {
            let v = _mm256_loadu_si256(line.as_ptr() as *const __m256i);
            _mm256_cmpeq_epi32_mask(v, _mm256_set1_epi32(word as i32))
        };
        let at = 8 + (equal as u32 | 1 << 7).trailing_zeros() as usize;
        // SAFETY: a line has 16 numbers and words of 4 bytes, and `at` is at most 15.
        unsafe { *line.get_unchecked(at) }
    }

    #[inline(always)]
    fn number_of_pair(self, line: &[u32; 16], pair: [u64; 2]) -> u32 {
        // SAFETY: `line` holds 64 bytes and `pair` 16.
        let equal = unsafe {
            let v = _mm512_loadu_si512(line.as_ptr() as *const __m512i);
            let wanted = _mm_loadu_si128(pair.as_ptr() as *const __m128i);
            _mm512_cmpeq_epi64_mask(v, _mm512_broadcast_i64x2(wanted))
        } as u32;
        number_beside(line, equal)
    }

    #[inline(always)]
    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16 {
        // SAFETY: register-only arithmetic.
        unsafe { _mm_shuffle_epi8(table.into(), indexes.into()) }.into()
    }

    #[inline(always)]
    unsafe fn expand_u64(
        self,
        values: *const u64,
        mask: u8,
        null: [u64; 2],
        out: *mut u64,
    ) -> *const u64 {
        // SAFETY: 8 words at `values` and at `out`.
        unsafe {
            let (null, words) = (
                _mm512_broadcast_i32x4(_mm_loadu_si128(null.as_ptr() as _)),
                _mm512_loadu_epi64(values as _),
            );
            _mm512_storeu_epi64(out as _, _mm512_mask_expand_epi64(null, mask, words));
            values.add(mask.count_ones() as usize)
        }
    }

    #[inline(always)]
    unsafe fn expand_u32(
        self,
        values: *const u32,
        mask: u8,
        null: u32,
        out: *mut u32,
    ) -> *const u32 {
        // SAFETY: 8 words at `values` and at `out`.
        unsafe {
            let (null, words) = (
                _mm256_set1_epi32(null as i32),
                _mm256_loadu_epi32(values as _),
            );
            _mm256_storeu_epi32(out as _, _mm256_mask_expand_epi32(null, mask, words));
            values.add(mask.count_ones() as usize)
        }
    }

    #[inline(always)]
    fn shuffle_lanes(self, tables: u8x64, indexes: u8x64) -> u8x64 {
        // SAFETY: register-only arithmetic.
        unsafe { _mm512_shuffle_epi8(tables.into(), indexes.into()) }.into()
    }

    #[inline(always)]
    fn add_pairs(self, sums: i32x16, values: i16x32) -> i32x16 {
        // SAFETY: register-only arithmetic.
        let pairs = unsafe { _mm512_madd_epi16(values.into(), _mm512_set1_epi16(1)) };
        sums + i32x16::from(pairs)
    }

    #[inline(always)]
    fn is_nonfinite_f32(self, values: f32x16) -> mask32x16 {
        // SAFETY: register-only arithmetic.
        let lanes = unsafe { _mm512_fpclass_ps_mask::<NONFINITE>(values.into()) };
        mask32x16::from_bitmask(lanes as u64)
    }

    #[inline(always)]
    fn is_nonfinite_f64(self, values: f64x8) -> mask64x8 {
        // SAFETY: register-only arithmetic.
        let lanes = unsafe { _mm512_fpclass_pd_mask::<NONFINITE>(values.into()) };
        mask64x8::from_bitmask(lanes as u64)
    }

    #[inline(always)]
    fn i64_to_f64(self, values: i64x8) -> f64x8 {
        values.cast()
    }

    #[inline(always)]
    fn f64_to_i64_sat(self, values: f64x8) -> i64x8 {
        // SAFETY: `Avx512` proves AVX-512DQ (`vcvttpd2qq`). Hardware returns `i64::MIN` for all
        // out-of-range inputs; adding `-1` where `values >= 2^63` saturates to `i64::MAX`.
        unsafe {
            i64x8::from(_mm512_cvttpd_epi64(values.into()))
                + values.simd_ge(f64x8::splat(i64::MAX as f64)).to_simd()
        }
    }

    #[inline(always)]
    fn add_mask<M: MaskElement, const N: usize>(
        self,
        counts: StdSimd<M, N>,
        mask: Mask<M, N>,
    ) -> StdSimd<M, N>
    where
        StdSimd<M, N>: Sub<Output = StdSimd<M, N>>,
    {
        if const { size_of::<M>() == 8 && N == 8 } {
            // SAFETY: `M` is 8 bytes and `N == 8`, so `StdSimd<M, N>` has the exact layout of
            // `__m512i`; `Avx512` proves AVX-512F/BW.
            unsafe {
                let acc: __m512i = transmute_copy(&counts);
                let out = vpaddq_masked(acc, _mm512_set1_epi64(1), mask.to_bitmask() as u8);
                return transmute_copy(&out);
            }
        }
        if const { size_of::<M>() == 4 && N == 16 } {
            // SAFETY: `M` is 4 bytes and `N == 16`, so `StdSimd<M, N>` has the exact layout of
            // `__m512i`; `Avx512` proves AVX-512F/BW.
            unsafe {
                let acc: __m512i = transmute_copy(&counts);
                let out = vpaddd_masked(acc, _mm512_set1_epi32(1), mask.to_bitmask() as u16);
                return transmute_copy(&out);
            }
        }
        counts - mask.to_simd()
    }

    #[inline(always)]
    fn mask_add_f64(self, acc: f64x8, mask: mask64x8, values: f64x8) -> f64x8 {
        // SAFETY: `Avx512` proves AVX-512F; register-only masked add preserves `acc` (including
        // `-0.0`) on unmasked lanes.
        unsafe {
            _mm512_mask_add_pd(
                acc.into(),
                mask.to_bitmask() as u8,
                acc.into(),
                values.into(),
            )
            .into()
        }
    }

    #[inline(always)]
    fn mask_add_f32(self, acc: f32x16, mask: mask32x16, values: f32x16) -> f32x16 {
        // SAFETY: `Avx512` proves AVX-512F; register-only masked add preserves `acc` on unmasked
        // lanes.
        unsafe {
            _mm512_mask_add_ps(
                acc.into(),
                mask.to_bitmask() as u16,
                acc.into(),
                values.into(),
            )
            .into()
        }
    }

    #[inline(always)]
    fn non_null_mask_f32_64(self, values: &[f32; 64]) -> u64 {
        // SAFETY: `values` holds 64 `f32`s (4 x 16 lanes); `Avx512` proves AVX-512F/BW/DQ.
        unsafe {
            let p = values.as_ptr();
            let k0 = _mm512_fpclass_ps_mask::<NONFINITE>(_mm512_loadu_ps(p));
            let k1 = _mm512_fpclass_ps_mask::<NONFINITE>(_mm512_loadu_ps(p.add(16)));
            let lo = kunpckwd(k1, k0);
            let k2 = _mm512_fpclass_ps_mask::<NONFINITE>(_mm512_loadu_ps(p.add(32)));
            let k3 = _mm512_fpclass_ps_mask::<NONFINITE>(_mm512_loadu_ps(p.add(48)));
            let hi = kunpckwd(k3, k2);
            !kunpckdq(hi, lo)
        }
    }

    #[inline(always)]
    fn non_null_mask_f64_64(self, values: &[f64; 64]) -> u64 {
        // SAFETY: `values` holds 64 `f64`s (8 x 8 lanes); `Avx512` proves AVX-512F/BW/DQ.
        unsafe {
            let p = values.as_ptr();
            let k0 = _mm512_fpclass_pd_mask::<NONFINITE>(_mm512_loadu_pd(p));
            let k1 = _mm512_fpclass_pd_mask::<NONFINITE>(_mm512_loadu_pd(p.add(8)));
            let k01 = kunpckbw(k1, k0);
            let k2 = _mm512_fpclass_pd_mask::<NONFINITE>(_mm512_loadu_pd(p.add(16)));
            let k3 = _mm512_fpclass_pd_mask::<NONFINITE>(_mm512_loadu_pd(p.add(24)));
            let k23 = kunpckbw(k3, k2);
            let lo = kunpckwd(k23, k01);
            let k4 = _mm512_fpclass_pd_mask::<NONFINITE>(_mm512_loadu_pd(p.add(32)));
            let k5 = _mm512_fpclass_pd_mask::<NONFINITE>(_mm512_loadu_pd(p.add(40)));
            let k45 = kunpckbw(k5, k4);
            let k6 = _mm512_fpclass_pd_mask::<NONFINITE>(_mm512_loadu_pd(p.add(48)));
            let k7 = _mm512_fpclass_pd_mask::<NONFINITE>(_mm512_loadu_pd(p.add(56)));
            let k67 = kunpckbw(k7, k6);
            let hi = kunpckwd(k67, k45);
            !kunpckdq(hi, lo)
        }
    }

    #[inline(always)]
    fn ne_mask_u64_64(self, values: &[u64; 64], null: u64) -> u64 {
        // SAFETY: `values` holds 64 `u64`s (8 x 8 lanes); `Avx512` proves AVX-512F/BW.
        unsafe {
            let p = values.as_ptr() as *const __m512i;
            let null = _mm512_set1_epi64(null as i64);
            let k0 = _mm512_cmpneq_epi64_mask(_mm512_loadu_si512(p), null);
            let k1 = _mm512_cmpneq_epi64_mask(_mm512_loadu_si512(p.add(1)), null);
            let k01 = kunpckbw(k1, k0);
            let k2 = _mm512_cmpneq_epi64_mask(_mm512_loadu_si512(p.add(2)), null);
            let k3 = _mm512_cmpneq_epi64_mask(_mm512_loadu_si512(p.add(3)), null);
            let k23 = kunpckbw(k3, k2);
            let lo = kunpckwd(k23, k01);
            let k4 = _mm512_cmpneq_epi64_mask(_mm512_loadu_si512(p.add(4)), null);
            let k5 = _mm512_cmpneq_epi64_mask(_mm512_loadu_si512(p.add(5)), null);
            let k45 = kunpckbw(k5, k4);
            let k6 = _mm512_cmpneq_epi64_mask(_mm512_loadu_si512(p.add(6)), null);
            let k7 = _mm512_cmpneq_epi64_mask(_mm512_loadu_si512(p.add(7)), null);
            let k67 = kunpckbw(k7, k6);
            let hi = kunpckwd(k67, k45);
            kunpckdq(hi, lo)
        }
    }

    #[inline(always)]
    fn ne_mask_u32_64(self, values: &[u32; 64], null: u32) -> u64 {
        // SAFETY: `values` holds 64 `u32`s (4 x 16 lanes); `Avx512` proves AVX-512F/BW.
        unsafe {
            let p = values.as_ptr() as *const __m512i;
            let null = _mm512_set1_epi32(null as i32);
            let k0 = _mm512_cmpneq_epi32_mask(_mm512_loadu_si512(p), null);
            let k1 = _mm512_cmpneq_epi32_mask(_mm512_loadu_si512(p.add(1)), null);
            let lo = kunpckwd(k1, k0);
            let k2 = _mm512_cmpneq_epi32_mask(_mm512_loadu_si512(p.add(2)), null);
            let k3 = _mm512_cmpneq_epi32_mask(_mm512_loadu_si512(p.add(3)), null);
            let hi = kunpckwd(k3, k2);
            kunpckdq(hi, lo)
        }
    }

    #[inline(always)]
    fn ne_mask_u16_64(self, values: &[u16; 64], null: u16) -> u64 {
        // SAFETY: `values` holds 64 `u16`s (2 x 32 lanes); `Avx512` proves AVX-512BW.
        unsafe {
            let p = values.as_ptr() as *const __m512i;
            let null = _mm512_set1_epi16(null as i16);
            let k0 = _mm512_cmpneq_epi16_mask(_mm512_loadu_si512(p), null);
            let k1 = _mm512_cmpneq_epi16_mask(_mm512_loadu_si512(p.add(1)), null);
            kunpckdq(k1, k0)
        }
    }

    #[inline(always)]
    fn ne_mask_u8_64(self, values: &[u8; 64], null: u8) -> u64 {
        // SAFETY: `values` holds 64 `u8`s (1 x 64 lanes); `Avx512` proves AVX-512BW.
        unsafe {
            let p = values.as_ptr() as *const __m512i;
            let null = _mm512_set1_epi8(null as i8);
            _mm512_cmpneq_epi8_mask(_mm512_loadu_si512(p), null)
        }
    }

    /// Joins the four 8-lane opmask registers in `k`-registers before expanding to 32 bytes.
    /// Converting each chunk via `to_bitmask()` and packing with `kunpckbw`/`kunpckwd` keeps
    /// multi-predicate 64-bit masks (such as `IN (2+)`) out of scalar spills and avoids repeated
    /// upper-half comparisons.
    #[inline(always)]
    fn booleans<M: MaskElement>(self, mask: Mask<M, 32>) -> u8x32 {
        if size_of::<M>() < 8 {
            return booleans(mask);
        }
        #[inline(always)]
        fn chunk_bits<M: MaskElement>(chunk: &[M; 8]) -> u8 {
            // SAFETY: the lanes are those of a mask.
            let m = unsafe { Mask::from_simd_unchecked(StdSimd::from_array(*chunk)) };
            m.to_bitmask() as u8
        }
        let masks = mask.to_simd().to_array();
        let (chunks, _) = masks.as_chunks::<8>();
        // SAFETY: `Avx512` proves AVX-512F, BW and VL; register-only mask packing and expand.
        unsafe {
            let lo = kunpckbw(chunk_bits(&chunks[1]), chunk_bits(&chunks[0]));
            let hi = kunpckbw(chunk_bits(&chunks[3]), chunk_bits(&chunks[2]));
            let all = kunpckwd(hi, lo);
            _mm256_maskz_mov_epi8(all, _mm256_set1_epi8(1)).into()
        }
    }

    #[inline(always)]
    unsafe fn write_rows(self, mut rows: u64, first: u32, out: *mut u32) -> usize {
        let mut written = 0;
        // SAFETY: `IOTA` holds 16 lanes, and `out` has room for 16 rows from each count on,
        // which grows by 16 at most.
        unsafe {
            let mut lanes = _mm512_add_epi32(
                _mm512_loadu_si512(IOTA.as_ptr() as *const __m512i),
                _mm512_set1_epi32(first as i32),
            );
            for _ in 0..4 {
                let kept = rows as u16;
                let compressed = _mm512_maskz_compress_epi32(kept, lanes);
                _mm512_storeu_si512(out.add(written) as *mut __m512i, compressed);
                written += kept.count_ones() as usize;
                rows >>= 16;
                lanes = _mm512_add_epi32(lanes, _mm512_set1_epi32(16));
            }
        }
        written
    }

    #[inline(always)]
    unsafe fn write_kept(self, rows: &[u32; 8], kept: u8, out: *mut u32) -> usize {
        // SAFETY: `out` has room for 8 rows.
        unsafe {
            let rows = _mm256_loadu_si256(rows.as_ptr() as *const __m256i);
            let compressed = _mm256_maskz_compress_epi32(kept, rows);
            _mm256_storeu_si256(out as *mut __m256i, compressed);
        }
        kept.count_ones() as usize
    }

    #[inline(always)]
    fn max_u32(self, values: &[u32]) -> u32 {
        // SAFETY: `Avx512` proves AVX-512F; loads stay within `values`.
        unsafe {
            let mut ptr = values.as_ptr();
            let mut rem = values.len();
            let mut m0 = _mm512_setzero_si512();
            let mut m1 = _mm512_setzero_si512();
            while rem >= 32 {
                m0 = _mm512_max_epu32(m0, _mm512_loadu_si512(ptr as *const __m512i));
                m1 = _mm512_max_epu32(m1, _mm512_loadu_si512(ptr.add(16) as *const __m512i));
                ptr = ptr.add(32);
                rem -= 32;
            }
            let mut m = _mm512_max_epu32(m0, m1);
            if rem >= 16 {
                m = _mm512_max_epu32(m, _mm512_loadu_si512(ptr as *const __m512i));
                ptr = ptr.add(16);
                rem -= 16;
            }
            let mut max = _mm512_reduce_max_epu32(m);
            for i in 0..rem {
                max = max.max(*ptr.add(i));
            }
            max
        }
    }

    #[inline(always)]
    unsafe fn compress_u8_64(self, src: *const u8, mask: u64, dst: *mut u8) -> usize {
        if mask == 0 {
            return 0;
        }
        if mask == u64::MAX {
            if src != dst {
                // SAFETY: caller guarantees 64 readable bytes at `src` and 64 writable at `dst`.
                unsafe { std::ptr::copy(src, dst, 64) };
            }
            return 64;
        }
        let mut written = 0usize;
        // SAFETY: 4 chunks of 16 bytes; before chunk `i`, `written <= i * 16 <= 48`.
        // Uses AVX-512F only (`vpmovzxbd`, `vpcompressd`, `vpmovdb`), no VBMI2 needed.
        unsafe {
            let mut m = mask;
            for i in 0..4 {
                let k16 = m as u16;
                m >>= 16;
                let v128 = _mm_loadu_si128(src.add(i * 16) as *const __m128i);
                let v32 = _mm512_cvtepu8_epi32(v128);
                let c32 = _mm512_maskz_compress_epi32(k16, v32);
                let c8 = _mm512_cvtepi32_epi8(c32);
                _mm_storeu_si128(dst.add(written) as *mut __m128i, c8);
                written += k16.count_ones() as usize;
            }
        }
        written
    }

    #[inline(always)]
    unsafe fn compress_u16_64(self, src: *const u16, mask: u64, dst: *mut u16) -> usize {
        if mask == 0 {
            return 0;
        }
        if mask == u64::MAX {
            if src != dst {
                // SAFETY: caller guarantees 64 readable elements at `src` and 64 writable at `dst`.
                unsafe { std::ptr::copy(src.cast::<u8>(), dst.cast::<u8>(), 64 * 2) };
            }
            return 64;
        }
        let mut written = 0usize;
        // SAFETY: 4 chunks of 16 `u16`s; before chunk `i`, `written <= i * 16 <= 48`.
        // Uses AVX-512F only (`vpmovzxwd`, `vpcompressd`, `vpmovdw`), no VBMI2 needed.
        unsafe {
            let mut m = mask;
            for i in 0..4 {
                let k16 = m as u16;
                m >>= 16;
                let v256 = _mm256_loadu_si256(src.add(i * 16) as *const __m256i);
                let v32 = _mm512_cvtepu16_epi32(v256);
                let c32 = _mm512_maskz_compress_epi32(k16, v32);
                let c16 = _mm512_cvtepi32_epi16(c32);
                _mm256_storeu_si256(dst.add(written) as *mut __m256i, c16);
                written += k16.count_ones() as usize;
            }
        }
        written
    }

    #[inline(always)]
    unsafe fn compress_u32_64(self, src: *const u32, mask: u64, dst: *mut u32) -> usize {
        if mask == 0 {
            return 0;
        }
        if mask == u64::MAX {
            if src != dst {
                // SAFETY: caller guarantees 64 readable elements at `src` and 64 writable at `dst`.
                unsafe { std::ptr::copy(src.cast::<u8>(), dst.cast::<u8>(), 64 * 4) };
            }
            return 64;
        }
        let mut written = 0usize;
        // SAFETY: 4 chunks of 16 `u32`s; before chunk `i`, `written <= i * 16 <= 48`.
        unsafe {
            let mut m = mask;
            for i in 0..4 {
                let k16 = m as u16;
                m >>= 16;
                let v = _mm512_loadu_si512(src.add(i * 16) as *const __m512i);
                let c = _mm512_maskz_compress_epi32(k16, v);
                _mm512_storeu_si512(dst.add(written) as *mut __m512i, c);
                written += k16.count_ones() as usize;
            }
        }
        written
    }

    #[inline(always)]
    unsafe fn compress_u64_64(self, src: *const u64, mask: u64, dst: *mut u64) -> usize {
        if mask == 0 {
            return 0;
        }
        if mask == u64::MAX {
            if src != dst {
                // SAFETY: caller guarantees 64 readable elements at `src` and 64 writable at `dst`.
                unsafe { std::ptr::copy(src.cast::<u8>(), dst.cast::<u8>(), 64 * 8) };
            }
            return 64;
        }
        let mut written = 0usize;
        // SAFETY: 8 chunks of 8 `u64`s; before chunk `i`, `written <= i * 8 <= 56`.
        unsafe {
            let mut m = mask;
            for i in 0..8 {
                let k8 = m as u8;
                m >>= 8;
                let v = _mm512_loadu_si512(src.add(i * 8) as *const __m512i);
                let c = _mm512_maskz_compress_epi64(k8, v);
                _mm512_storeu_si512(dst.add(written) as *mut __m512i, c);
                written += k8.count_ones() as usize;
            }
        }
        written
    }

    #[inline(always)]
    fn is_non_decreasing_i64(
        self,
        values: &[i64],
        sentinel: i64,
        prev: &mut Option<i64>,
        has_seen_sentinel: &mut bool,
    ) -> bool {
        if values.is_empty() {
            return true;
        }
        // SAFETY: `Avx512` proves AVX-512F; loads stay within `values`.
        unsafe {
            let sent_v = _mm512_set1_epi64(sentinel);
            if *has_seen_sentinel {
                let mut i = 0;
                while i + 8 <= values.len() {
                    let v = _mm512_loadu_si512(values.as_ptr().add(i) as *const __m512i);
                    if _mm512_cmpeq_epi64_mask(v, sent_v) != 0xFF {
                        return false;
                    }
                    i += 8;
                }
                return is_non_decreasing_i64_scalar(
                    &values[i..],
                    sentinel,
                    prev,
                    has_seen_sentinel,
                );
            }
            if !is_non_decreasing_i64_scalar(&values[..1], sentinel, prev, has_seen_sentinel) {
                return false;
            }
            if *has_seen_sentinel {
                return self.is_non_decreasing_i64(&values[1..], sentinel, prev, has_seen_sentinel);
            }
            let mut i = 1usize;
            while i + 8 <= values.len() {
                let cur = _mm512_loadu_si512(values.as_ptr().add(i) as *const __m512i);
                if _mm512_cmpeq_epi64_mask(cur, sent_v) != 0 {
                    *prev = Some(values[i - 1]);
                    if !is_non_decreasing_i64_scalar(
                        &values[i..i + 8],
                        sentinel,
                        prev,
                        has_seen_sentinel,
                    ) {
                        return false;
                    }
                    i += 8;
                    if *has_seen_sentinel {
                        return self.is_non_decreasing_i64(
                            &values[i..],
                            sentinel,
                            prev,
                            has_seen_sentinel,
                        );
                    }
                    continue;
                }
                let prev_v = _mm512_loadu_si512(values.as_ptr().add(i - 1) as *const __m512i);
                if _mm512_cmplt_epi64_mask(cur, prev_v) != 0 {
                    return false;
                }
                i += 8;
            }
            *prev = Some(values[i - 1]);
            is_non_decreasing_i64_scalar(&values[i..], sentinel, prev, has_seen_sentinel)
        }
    }
}

/// Adds `ones` to `acc` in lanes where `k` is set, emitting a single masked `vpaddq`
/// instead of LLVM's `vpmovm2q` + `vpsubq`.
///
/// # Safety
/// The CPU supports AVX-512F and AVX-512BW.
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn vpaddq_masked(mut acc: __m512i, ones: __m512i, k: u8) -> __m512i {
    // SAFETY: forwarded to the caller; register-only masked integer add.
    unsafe {
        asm!(
            "vpaddq {acc} {{{k}}}, {acc}, {ones}",
            acc = inout(zmm_reg) acc,
            ones = in(zmm_reg) ones,
            k = in(kreg) k,
            options(pure, nomem, nostack, preserves_flags),
        );
    }
    acc
}

/// Adds `ones` to `acc` in lanes where `k` is set, emitting a single masked `vpaddd`
/// instead of LLVM's `vpmovm2d` + `vpsubd`.
///
/// # Safety
/// The CPU supports AVX-512F and AVX-512BW.
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn vpaddd_masked(mut acc: __m512i, ones: __m512i, k: u16) -> __m512i {
    // SAFETY: forwarded to the caller; register-only masked integer add.
    unsafe {
        asm!(
            "vpaddd {acc} {{{k}}}, {acc}, {ones}",
            acc = inout(zmm_reg) acc,
            ones = in(zmm_reg) ones,
            k = in(kreg) k,
            options(pure, nomem, nostack, preserves_flags),
        );
    }
    acc
}

/// Packs two 8-bit opmask registers (`hi` into bits 8..16, `lo` into bits 0..8) in mask
/// registers, preventing LLVM's SLP vectorizer from scattering masks through `vpinsrb` + `vpsllvq`.
///
/// # Safety
/// The CPU supports AVX-512F and AVX-512BW.
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn kunpckbw(hi: u8, lo: u8) -> u16 {
    let out: u16;
    // SAFETY: forwarded to the caller; pure register-only opmask instruction.
    unsafe {
        asm!(
            "kunpckbw {out}, {hi}, {lo}",
            out = lateout(kreg) out,
            hi = in(kreg) hi,
            lo = in(kreg) lo,
            options(pure, nomem, nostack, preserves_flags),
        );
    }
    out
}

/// Packs two 16-bit opmask registers (`hi` into bits 16..32, `lo` into bits 0..16).
///
/// # Safety
/// The CPU supports AVX-512F and AVX-512BW.
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn kunpckwd(hi: u16, lo: u16) -> u32 {
    let out: u32;
    // SAFETY: forwarded to the caller; pure register-only opmask instruction.
    unsafe {
        asm!(
            "kunpckwd {out}, {hi}, {lo}",
            out = lateout(kreg) out,
            hi = in(kreg) hi,
            lo = in(kreg) lo,
            options(pure, nomem, nostack, preserves_flags),
        );
    }
    out
}

/// Packs two 32-bit opmask registers (`hi` into bits 32..64, `lo` into bits 0..32).
///
/// # Safety
/// The CPU supports AVX-512F and AVX-512BW.
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn kunpckdq(hi: u32, lo: u32) -> u64 {
    let out: u64;
    // SAFETY: forwarded to the caller; pure register-only opmask instruction.
    unsafe {
        asm!(
            "kunpckdq {out}, {hi}, {lo}",
            out = lateout(kreg) out,
            hi = in(kreg) hi,
            lo = in(kreg) lo,
            options(pure, nomem, nostack, preserves_flags),
        );
    }
    out
}
