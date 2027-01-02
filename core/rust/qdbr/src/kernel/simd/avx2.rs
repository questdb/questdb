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

//! The AVX2 tier: 4 words per register. [`run`] is the `#[target_feature]`
//! entry point that [`super::dispatch`] calls once it holds a [`super::Tier`]
//! of AVX2.
//!
//! Every `unsafe` block below calls AVX2 intrinsics, which an [`Avx2`]
//! token proves the CPU runs (only [`run`] makes one); its loads and stores
//! go through pointers to arrays at least as large as the access, as each
//! block states.

use super::{
    booleans, build_expand, is_non_decreasing_i64_scalar, number_beside, KeyRange, Simd, SimdTask,
    Words, CHUNK, COMPRESS8,
};
use crate::kernel::hash::{WORD_M0, WORD_M1, WORD_M2, WORD_M3, WORD_S0, WORD_S1};
use std::arch::x86_64::*;
use std::mem::{transmute, transmute_copy};
use std::simd::{
    f32x16, f64x8, i16x16, i16x32, i32x16, i32x8, i64x8, mask32x16, mask64x8, u16x32, u32x16,
    u64x8, u8x16, u8x32, u8x64, Mask, MaskElement,
};

#[derive(Clone, Copy)]
pub struct Avx2(());

/// Runs `task` with AVX2 code.
///
/// # Safety
///
/// The CPU supports AVX2, FMA, POPCNT, BMI1 and BMI2 (or, in macOS tests forcing AVX2 under
/// Rosetta 2, AVX2, FMA and POPCNT).
#[cfg(not(all(test, target_os = "macos")))]
#[target_feature(enable = "avx2,fma,popcnt,bmi1,bmi2")]
pub unsafe fn run<T: SimdTask>(task: T) -> T::Output {
    task.run(Avx2(()))
}

/// Runs `task` out of line with AVX2 code so repeated callers share one compiled copy.
///
/// # Safety
///
/// The CPU supports AVX2, FMA, POPCNT, BMI1 and BMI2.
#[cfg(not(all(test, target_os = "macos")))]
#[target_feature(enable = "avx2,fma,popcnt,bmi1,bmi2")]
#[inline(never)]
unsafe fn call_out_of_line<T: SimdTask>(task: T) -> T::Output {
    task.run(Avx2(()))
}

/// Runs `task` with AVX2 code on macOS tests.
///
/// Rosetta 2 translates AVX2, FMA and POPCNT when forced via `QDB_KERNEL_TEST_FORCE_ISA=avx2`,
/// but traps with SIGILL on VEX-encoded BMI1/BMI2 instructions (`andn`, `blsr`, `bzhi`, `shrx`,
/// `mulx`). Real Intel Macs advertise BMI1 and BMI2 in CPUID and execute the full `run_bmi`
/// path; Rosetta 2 hides them and executes `run_no_bmi`.
///
/// # Safety
///
/// The CPU supports AVX2, FMA and POPCNT (and BMI1/BMI2 when CPUID reports them).
#[cfg(all(test, target_os = "macos"))]
pub unsafe fn run<T: SimdTask>(task: T) -> T::Output {
    #[target_feature(enable = "avx2,fma,popcnt,bmi1,bmi2")]
    unsafe fn run_bmi<T: SimdTask>(task: T) -> T::Output {
        task.run(Avx2(()))
    }

    #[target_feature(enable = "avx2,fma,popcnt")]
    unsafe fn run_no_bmi<T: SimdTask>(task: T) -> T::Output {
        task.run(Avx2(()))
    }

    // SAFETY: forwarded to the caller; CPUID proves BMI1 and BMI2 before calling `run_bmi`.
    unsafe {
        if is_x86_feature_detected!("bmi1") && is_x86_feature_detected!("bmi2") {
            run_bmi(task)
        } else {
            run_no_bmi(task)
        }
    }
}

/// Runs `task` out of line with AVX2 code on macOS tests.
///
/// # Safety
///
/// The CPU supports AVX2, FMA and POPCNT (and BMI1/BMI2 when CPUID reports them).
#[cfg(all(test, target_os = "macos"))]
#[inline(never)]
unsafe fn call_out_of_line<T: SimdTask>(task: T) -> T::Output {
    // SAFETY: Caller guarantees CPU support; `run` selects `run_bmi` vs `run_no_bmi`.
    unsafe { run(task) }
}

impl Simd for Avx2 {
    const REGISTER_BYTES: usize = 16 * 32;
    const HAS_FMA: bool = true;
    const COMPARES_WORDS: bool = true;
    const HAS_I64_ORDER: bool = true;
    const HAS_I32_ORDER: bool = true;
    const HAS_F64_ORDER: bool = true;
    const HAS_SHUFFLE: bool = true;
    const REG_BITSET_MAX_BITS: usize = 256;
    const HAS_WIDE_GATHER_4X8: bool = true;

    #[inline(always)]
    fn call<T: SimdTask>(self, task: T) -> T::Output {
        // SAFETY: `run` constructs `Avx2` only after CPU feature detection proves AVX2 support.
        unsafe { call_out_of_line(task) }
    }

    #[inline(always)]
    fn hash_words(self, words: &Words, hashes: &mut [u64; CHUNK], len: usize) {
        let (sources, _) = words.0.as_chunks::<4>();
        let (targets, _) = hashes.as_chunks_mut::<4>();
        // SAFETY: `src` and `dst` hold 4 words each.
        unsafe {
            let s0 = _mm256_set1_epi64x(WORD_S0 as i64);
            let s1 = _mm256_set1_epi64x(WORD_S1 as i64);
            let m0 = _mm256_set1_epi64x(WORD_M0 as i64);
            let m1 = _mm256_set1_epi64x(WORD_M1 as i64);
            let m2 = _mm256_set1_epi64x(WORD_M2 as i64);
            let m3 = _mm256_set1_epi64x(WORD_M3 as i64);
            for (src, dst) in sources.iter().zip(targets).take(len.div_ceil(4)) {
                let k = _mm256_loadu_si256(src.as_ptr() as *const __m256i);
                // `_mm256_mul_epu32` multiplies the low halves of the 64-bit
                // lanes, so the seeds need no masking.
                let a = _mm256_mul_epu32(_mm256_xor_si256(k, s0), m0);
                let b = _mm256_mul_epu32(_mm256_xor_si256(_mm256_srli_epi64::<32>(k), s1), m1);
                let x = _mm256_xor_si256(a, _mm256_shuffle_epi32::<0xB1>(b));
                let x = _mm256_xor_si256(x, _mm256_srli_epi64::<32>(x));
                let c = _mm256_mul_epu32(x, m2);
                let d = _mm256_mul_epu32(_mm256_srli_epi64::<32>(x), m3);
                let y = _mm256_xor_si256(c, _mm256_shuffle_epi32::<0xB1>(d));
                let h = _mm256_xor_si256(y, _mm256_slli_epi64::<32>(y));
                _mm256_storeu_si256(dst.as_mut_ptr() as *mut __m256i, h);
            }
        }
    }

    #[inline(always)]
    fn fold_range(self, words: &Words, len: usize, sentinel: i64, range: &mut KeyRange) {
        let (quads, _) = words.0.as_chunks::<4>();
        // SAFETY: each `quad` holds 4 words; `mins` and `maxes` hold 4.
        unsafe {
            let sentinels = _mm256_set1_epi64x(sentinel);
            let largest = _mm256_set1_epi64x(i64::MAX);
            let smallest = _mm256_set1_epi64x(i64::MIN);
            let mut min = _mm256_set1_epi64x(range.min);
            let mut max = _mm256_set1_epi64x(range.max);
            let mut seen = _mm256_setzero_si256();
            for quad in quads.iter().take(len.div_ceil(4)) {
                let v = _mm256_loadu_si256(quad.as_ptr() as *const __m256i);
                let is_sentinel = _mm256_cmpeq_epi64(v, sentinels);
                seen = _mm256_or_si256(seen, is_sentinel);
                let for_min = _mm256_blendv_epi8(v, largest, is_sentinel);
                let for_max = _mm256_blendv_epi8(v, smallest, is_sentinel);
                min = _mm256_blendv_epi8(min, for_min, _mm256_cmpgt_epi64(min, for_min));
                max = _mm256_blendv_epi8(max, for_max, _mm256_cmpgt_epi64(for_max, max));
            }
            let mut mins = [0i64; 4];
            let mut maxes = [0i64; 4];
            _mm256_storeu_si256(mins.as_mut_ptr() as *mut __m256i, min);
            _mm256_storeu_si256(maxes.as_mut_ptr() as *mut __m256i, max);
            range.min = mins.into_iter().fold(i64::MAX, i64::min);
            range.max = maxes.into_iter().fold(i64::MIN, i64::max);
            range.has_sentinel |= _mm256_movemask_epi8(seen) != 0;
        }
    }

    #[inline(always)]
    fn number_of_u64(self, line: &[u32; 16], word: u64) -> u32 {
        // SAFETY: `line` holds 64 bytes.
        let equal = unsafe {
            let p = line.as_ptr() as *const __m256i;
            let wanted = _mm256_set1_epi64x(word as i64);
            let eq0 = _mm256_cmpeq_epi64(_mm256_loadu_si256(p), wanted);
            let eq1 = _mm256_cmpeq_epi64(_mm256_loadu_si256(p.add(1)), wanted);
            let m0 = _mm256_movemask_pd(_mm256_castsi256_pd(eq0)) as u32;
            let m1 = _mm256_movemask_pd(_mm256_castsi256_pd(eq1)) as u32;
            m0 | (m1 << 4)
        };
        // the lanes from 5 on hold numbers
        let at = 10 + (equal | 1 << 5).trailing_zeros() as usize;
        // SAFETY: a line has 16 numbers and words of 4 bytes, and `at` is at most 15.
        unsafe { *line.get_unchecked(at) }
    }

    #[inline(always)]
    fn number_of_u32(self, line: &[u32; 16], word: u32) -> u32 {
        // SAFETY: `line` holds 32 bytes and more.
        let equal = unsafe {
            let v = _mm256_loadu_si256(line.as_ptr() as *const __m256i);
            let equal = _mm256_cmpeq_epi32(v, _mm256_set1_epi32(word as i32));
            _mm256_movemask_ps(_mm256_castsi256_ps(equal)) as u32
        };
        let at = 8 + (equal | 1 << 7).trailing_zeros() as usize;
        // SAFETY: a line has 16 numbers and words of 4 bytes, and `at` is at most 15.
        unsafe { *line.get_unchecked(at) }
    }

    #[inline(always)]
    fn number_of_pair(self, line: &[u32; 16], pair: [u64; 2]) -> u32 {
        // SAFETY: `line` holds 64 bytes and `pair` 16.
        let equal = unsafe {
            let p = line.as_ptr() as *const __m256i;
            let wanted = _mm_loadu_si128(pair.as_ptr() as *const __m128i);
            let wanted = _mm256_broadcastsi128_si256(wanted);
            let eq0 = _mm256_cmpeq_epi64(_mm256_loadu_si256(p), wanted);
            let eq1 = _mm256_cmpeq_epi64(_mm256_loadu_si256(p.add(1)), wanted);
            // the pack takes the lower halves of both first
            let equal = _mm256_permute4x64_epi64::<0xD8>(_mm256_packs_epi32(eq0, eq1));
            _mm256_movemask_ps(_mm256_castsi256_ps(equal)) as u32
        };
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
        /// Writes 4 of the words.
        #[inline(always)]
        unsafe fn half(values: *const u64, mask: u8, null: [u64; 2], out: *mut u64) {
            // SAFETY: the table row holds 32 bytes, and the rest is forwarded to the caller.
            unsafe {
                let null = _mm256_broadcastsi128_si256(_mm_loadu_si128(null.as_ptr() as _));
                let null = _mm256_castsi256_ps(null);
                let places = EXPAND4_U64[mask as usize].as_ptr() as *const __m256i;
                let halves = _mm256_loadu_si256(places);
                let taken = _mm256_permutevar8x32_ps(_mm256_loadu_ps(values as *const f32), halves);
                // the sign of a half tells that its lane takes no value
                let lanes = _mm256_blendv_ps(taken, null, _mm256_castsi256_ps(halves));
                _mm256_storeu_ps(out as *mut f32, lanes);
            }
        }
        let (low, high) = (mask & 15, mask >> 4);
        // SAFETY: 4 words of the 8 at `out` each, and 4 at `values`, behind at most the 4 that the
        // first half takes.
        unsafe {
            half(values, low, null, out);
            half(
                values.add(low.count_ones() as usize),
                high,
                null,
                out.add(4),
            );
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
        // SAFETY: 8 words at `values` and at `out`; the table row holds 8 bytes. As above, the sign
        // of a lane tells that it takes no value.
        unsafe {
            let null = _mm256_castsi256_ps(_mm256_set1_epi32(null as i32));
            let places = EXPAND8[mask as usize].as_ptr() as *const __m128i;
            let lanes = _mm256_cvtepi8_epi32(_mm_loadl_epi64(places));
            let taken = _mm256_permutevar8x32_ps(_mm256_loadu_ps(values as *const f32), lanes);
            let lanes = _mm256_blendv_ps(taken, null, _mm256_castsi256_ps(lanes));
            _mm256_storeu_ps(out as *mut f32, lanes);
            values.add(mask.count_ones() as usize)
        }
    }

    #[inline(always)]
    fn shuffle_256(self, tables: u8x32, indexes: u8x32) -> u8x32 {
        // SAFETY: register-only AVX2 arithmetic (`vpshufb ymm`).
        unsafe { _mm256_shuffle_epi8(tables.into(), indexes.into()) }.into()
    }

    #[inline(always)]
    fn shuffle_lanes(self, tables: u8x64, indexes: u8x64) -> u8x64 {
        // SAFETY: register-only arithmetic, over the halves of 64 bytes.
        unsafe {
            let tables: [__m256i; 2] = transmute(tables);
            let indexes: [__m256i; 2] = transmute(indexes);
            transmute([
                _mm256_shuffle_epi8(tables[0], indexes[0]),
                _mm256_shuffle_epi8(tables[1], indexes[1]),
            ])
        }
    }

    #[inline(always)]
    fn add_pairs(self, sums: i32x16, values: i16x32) -> i32x16 {
        let mut pairs = [0; 16];
        let (targets, _) = pairs.as_chunks_mut::<8>();
        let (sources, _) = values.as_array().as_chunks::<16>();
        for (target, source) in targets.iter_mut().zip(sources) {
            // SAFETY: register-only arithmetic.
            let added = unsafe {
                _mm256_madd_epi16(i16x16::from_array(*source).into(), _mm256_set1_epi16(1))
            };
            *target = i32x8::from(added).to_array();
        }
        sums + i32x16::from_array(pairs)
    }

    #[inline(always)]
    fn is_nonfinite_f32(self, values: f32x16) -> mask32x16 {
        // SAFETY: register-only AVX2 arithmetic; `|x| >= +inf` (unordered or not-less-than)
        // stays in the FP domain and yields all-ones for +/-inf and NaNs, 0 for finite values.
        unsafe {
            let v: [__m256; 2] = transmute(values);
            let abs_mask = _mm256_castsi256_ps(_mm256_set1_epi32(0x7FFF_FFFF));
            let inf = _mm256_set1_ps(f32::INFINITY);
            let m0 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_NLT_UQ>(
                _mm256_and_ps(v[0], abs_mask),
                inf,
            ));
            let m1 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_NLT_UQ>(
                _mm256_and_ps(v[1], abs_mask),
                inf,
            ));
            Mask::from_simd_unchecked(transmute::<[__m256i; 2], i32x16>([m0, m1]))
        }
    }

    #[inline(always)]
    fn is_nonfinite_f64(self, values: f64x8) -> mask64x8 {
        // SAFETY: register-only AVX2 arithmetic; `|x| >= +inf` (unordered or not-less-than)
        // stays in the FP domain and yields all-ones for +/-inf and NaNs, 0 for finite values.
        unsafe {
            let v: [__m256d; 2] = transmute(values);
            let abs_mask = _mm256_castsi256_pd(_mm256_set1_epi64x(0x7FFF_FFFF_FFFF_FFFFu64 as i64));
            let inf = _mm256_set1_pd(f64::INFINITY);
            let m0 = _mm256_castpd_si256(_mm256_cmp_pd::<_CMP_NLT_UQ>(
                _mm256_and_pd(v[0], abs_mask),
                inf,
            ));
            let m1 = _mm256_castpd_si256(_mm256_cmp_pd::<_CMP_NLT_UQ>(
                _mm256_and_pd(v[1], abs_mask),
                inf,
            ));
            Mask::from_simd_unchecked(transmute::<[__m256i; 2], i64x8>([m0, m1]))
        }
    }

    #[inline(always)]
    fn is_finite_f32(self, values: f32x16) -> mask32x16 {
        // SAFETY: register-only AVX2 arithmetic; `|x| < +inf` (ordered less-than) is true iff
        // `x` is finite.
        unsafe {
            let v: [__m256; 2] = transmute(values);
            let abs_mask = _mm256_castsi256_ps(_mm256_set1_epi32(0x7FFF_FFFF));
            let inf = _mm256_set1_ps(f32::INFINITY);
            let m0 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_LT_OQ>(
                _mm256_and_ps(v[0], abs_mask),
                inf,
            ));
            let m1 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_LT_OQ>(
                _mm256_and_ps(v[1], abs_mask),
                inf,
            ));
            Mask::from_simd_unchecked(transmute::<[__m256i; 2], i32x16>([m0, m1]))
        }
    }

    #[inline(always)]
    fn is_finite_f64(self, values: f64x8) -> mask64x8 {
        // SAFETY: register-only AVX2 arithmetic; `|x| < +inf` (ordered less-than) is true iff
        // `x` is finite.
        unsafe {
            let v: [__m256d; 2] = transmute(values);
            let abs_mask = _mm256_castsi256_pd(_mm256_set1_epi64x(0x7FFF_FFFF_FFFF_FFFFu64 as i64));
            let inf = _mm256_set1_pd(f64::INFINITY);
            let m0 = _mm256_castpd_si256(_mm256_cmp_pd::<_CMP_LT_OQ>(
                _mm256_and_pd(v[0], abs_mask),
                inf,
            ));
            let m1 = _mm256_castpd_si256(_mm256_cmp_pd::<_CMP_LT_OQ>(
                _mm256_and_pd(v[1], abs_mask),
                inf,
            ));
            Mask::from_simd_unchecked(transmute::<[__m256i; 2], i64x8>([m0, m1]))
        }
    }

    #[inline(always)]
    fn non_null_mask_f32_64(self, values: &[f32; 64]) -> u64 {
        // SAFETY: `values` holds 64 `f32`s (8 x 8 lanes).
        unsafe {
            let p = values.as_ptr();
            let abs_mask = _mm256_castsi256_ps(_mm256_set1_epi32(0x7FFF_FFFF));
            let inf = _mm256_set1_ps(f32::INFINITY);
            let mut mask = 0u64;
            for i in 0..8 {
                let v = _mm256_and_ps(_mm256_loadu_ps(p.add(i * 8)), abs_mask);
                let finite = _mm256_cmp_ps::<_CMP_LT_OQ>(v, inf);
                mask |= (_mm256_movemask_ps(finite) as u32 as u64) << (i * 8);
            }
            mask
        }
    }

    #[inline(always)]
    fn non_null_mask_f64_64(self, values: &[f64; 64]) -> u64 {
        // SAFETY: `values` holds 64 `f64`s (16 x 4 lanes).
        unsafe {
            let p = values.as_ptr();
            let abs_mask = _mm256_castsi256_pd(_mm256_set1_epi64x(0x7FFF_FFFF_FFFF_FFFFu64 as i64));
            let inf = _mm256_set1_pd(f64::INFINITY);
            let mut mask = 0u64;
            for i in 0..16 {
                let v = _mm256_and_pd(_mm256_loadu_pd(p.add(i * 4)), abs_mask);
                let finite = _mm256_cmp_pd::<_CMP_LT_OQ>(v, inf);
                mask |= (_mm256_movemask_pd(finite) as u32 as u64) << (i * 4);
            }
            mask
        }
    }

    #[inline(always)]
    fn ne_mask_u64_64(self, values: &[u64; 64], null: u64) -> u64 {
        // SAFETY: `values` holds 64 `u64`s (16 x 4 lanes).
        unsafe {
            let p = values.as_ptr() as *const __m256i;
            let null = _mm256_set1_epi64x(null as i64);
            let mut mask = 0u64;
            for i in 0..16 {
                let eq = _mm256_cmpeq_epi64(_mm256_loadu_si256(p.add(i)), null);
                mask |= (_mm256_movemask_pd(_mm256_castsi256_pd(eq)) as u32 as u64) << (i * 4);
            }
            !mask
        }
    }

    #[inline(always)]
    fn ne_mask_u32_64(self, values: &[u32; 64], null: u32) -> u64 {
        // SAFETY: `values` holds 64 `u32`s (8 x 8 lanes).
        unsafe {
            let p = values.as_ptr() as *const __m256i;
            let null = _mm256_set1_epi32(null as i32);
            let mut mask = 0u64;
            for i in 0..8 {
                let eq = _mm256_cmpeq_epi32(_mm256_loadu_si256(p.add(i)), null);
                mask |= (_mm256_movemask_ps(_mm256_castsi256_ps(eq)) as u32 as u64) << (i * 8);
            }
            !mask
        }
    }

    #[inline(always)]
    fn ne_mask_u16_64(self, values: &[u16; 64], null: u16) -> u64 {
        // SAFETY: `values` holds 64 `u16`s (4 x 16 lanes).
        unsafe {
            let p = values.as_ptr() as *const __m256i;
            let null = _mm256_set1_epi16(null as i16);
            let e0 = _mm256_cmpeq_epi16(_mm256_loadu_si256(p), null);
            let e1 = _mm256_cmpeq_epi16(_mm256_loadu_si256(p.add(1)), null);
            let e2 = _mm256_cmpeq_epi16(_mm256_loadu_si256(p.add(2)), null);
            let e3 = _mm256_cmpeq_epi16(_mm256_loadu_si256(p.add(3)), null);
            // `_mm256_packs_epi16` interleaves 128-bit lanes; `0xD8` restores 0..32 order.
            let lo = _mm256_permute4x64_epi64::<0xD8>(_mm256_packs_epi16(e0, e1));
            let hi = _mm256_permute4x64_epi64::<0xD8>(_mm256_packs_epi16(e2, e3));
            let m0 = _mm256_movemask_epi8(lo) as u32 as u64;
            let m1 = _mm256_movemask_epi8(hi) as u32 as u64;
            !(m0 | (m1 << 32))
        }
    }

    #[inline(always)]
    fn ne_mask_u8_64(self, values: &[u8; 64], null: u8) -> u64 {
        // SAFETY: `values` holds 64 `u8`s (2 x 32 lanes).
        unsafe {
            let p = values.as_ptr() as *const __m256i;
            let null = _mm256_set1_epi8(null as i8);
            let e0 = _mm256_cmpeq_epi8(_mm256_loadu_si256(p), null);
            let e1 = _mm256_cmpeq_epi8(_mm256_loadu_si256(p.add(1)), null);
            let m0 = _mm256_movemask_epi8(e0) as u32 as u64;
            let m1 = _mm256_movemask_epi8(e1) as u32 as u64;
            !(m0 | (m1 << 32))
        }
    }

    /// The packs of the compiler cross the lanes of 128 bits at every step, where one
    /// permutation after the last does.
    #[inline(always)]
    fn booleans<M: MaskElement>(self, mask: Mask<M, 32>) -> u8x32 {
        // SAFETY: the vectors of a mask have 32 bytes for each byte of its elements.
        unsafe {
            let mask = mask.to_simd();
            let words: [__m256i; 2] = match size_of::<M>() {
                2 => transmute_copy(&mask),
                4 => pack(transmute_copy(&mask)),
                8 => {
                    let [a, b, c, d, e, f, g, h] = transmute_copy(&mask);
                    let [ab, cd] = pack([a, b, c, d]);
                    let [ef, gh] = pack([e, f, g, h]);
                    pack([ab, cd, ef, gh])
                }
                _ => return booleans(Mask::from_simd_unchecked(mask)),
            };
            let bytes = _mm256_packs_epi16(words[0], words[1]);
            // each lane of the packs holds a half of every vector: 8, 4 or 2 bytes
            let bytes = match size_of::<M>() {
                2 => _mm256_permute4x64_epi64::<0b11_01_10_00>(bytes),
                4 => {
                    let order = _mm256_setr_epi32(0, 4, 1, 5, 2, 6, 3, 7);
                    _mm256_permutevar8x32_epi32(bytes, order)
                }
                _ => {
                    let order = _mm_setr_epi8(0, 1, 8, 9, 2, 3, 10, 11, 4, 5, 12, 13, 6, 7, 14, 15);
                    let bytes = _mm256_permute4x64_epi64::<0b11_01_10_00>(bytes);
                    _mm256_shuffle_epi8(bytes, _mm256_broadcastsi128_si256(order))
                }
            };
            _mm256_and_si256(bytes, _mm256_set1_epi8(1)).into()
        }
    }

    #[inline(always)]
    fn reg_bitset_u64_64(
        self,
        table: &[u64; 16],
        _word_count: usize,
        d: &[u64x8; 8],
        valid_mask: u64,
    ) -> u64 {
        // SAFETY: `table` holds 128 bytes (>= 32 bytes) and `Avx2` proves AVX2 support.
        unsafe {
            let tbl = _mm256_loadu_si256(table.as_ptr() as *const __m256i);
            let v31 = _mm256_set1_epi32(31);
            let mut hits = 0u64;
            for (i, &chunk) in d.iter().enumerate() {
                let [lo, hi]: [__m256i; 2] = transmute(chunk);
                let packed = _mm256_permute4x64_epi64::<0xD8>(_mm256_castps_si256(
                    _mm256_shuffle_ps::<0x88>(_mm256_castsi256_ps(lo), _mm256_castsi256_ps(hi)),
                ));
                let m = avx2_reg_bitset_8(tbl, v31, packed);
                hits |= (m as u64) << (i * 8);
            }
            hits & valid_mask
        }
    }

    #[inline(always)]
    fn reg_bitset_u32_64(
        self,
        table: &[u64; 16],
        _word_count: usize,
        d: &[u32x16; 4],
        valid_mask: u64,
    ) -> u64 {
        // SAFETY: `table` holds 128 bytes (>= 32 bytes) and `Avx2` proves AVX2 support.
        unsafe {
            let tbl = _mm256_loadu_si256(table.as_ptr() as *const __m256i);
            let v31 = _mm256_set1_epi32(31);
            let mut hits = 0u64;
            for (i, &chunk) in d.iter().enumerate() {
                let [lo, hi]: [__m256i; 2] = transmute(chunk);
                let m0 = avx2_reg_bitset_8(tbl, v31, lo) as u64;
                let m1 = avx2_reg_bitset_8(tbl, v31, hi) as u64;
                hits |= (m0 | (m1 << 8)) << (i * 16);
            }
            hits & valid_mask
        }
    }

    #[inline(always)]
    fn reg_bitset_u16_64(
        self,
        table: &[u64; 16],
        _word_count: usize,
        d: &[u16x32; 2],
        valid_mask: u64,
    ) -> u64 {
        // SAFETY: `table` holds 128 bytes (>= 32 bytes) and `Avx2` proves AVX2 support.
        unsafe {
            let tbl = _mm256_loadu_si256(table.as_ptr() as *const __m256i);
            let v31 = _mm256_set1_epi32(31);
            let mut hits = 0u64;
            for (i, &chunk) in d.iter().enumerate() {
                let lanes: [__m128i; 4] = transmute(chunk);
                for (j, lane) in lanes.into_iter().enumerate() {
                    let m = avx2_reg_bitset_8(tbl, v31, _mm256_cvtepu16_epi32(lane));
                    hits |= (m as u64) << (i * 32 + j * 8);
                }
            }
            hits & valid_mask
        }
    }

    #[inline(always)]
    fn reg_bitset_u8_64(
        self,
        table: &[u64; 16],
        _word_count: usize,
        d: u8x64,
        valid_mask: u64,
    ) -> u64 {
        // SAFETY: `table` holds 128 bytes (>= 32 bytes) and `Avx2` proves AVX2 support.
        unsafe {
            let tbl = _mm256_loadu_si256(table.as_ptr() as *const __m256i);
            let v31 = _mm256_set1_epi32(31);
            let bytes = d.as_array();
            let mut hits = 0u64;
            for i in 0..8 {
                let raw = _mm_loadl_epi64(bytes.as_ptr().add(i * 8) as *const __m128i);
                let m = avx2_reg_bitset_8(tbl, v31, _mm256_cvtepu8_epi32(raw));
                hits |= (m as u64) << (i * 8);
            }
            hits & valid_mask
        }
    }

    #[inline(always)]
    unsafe fn gather_4x8_stride(
        self,
        src_base: *const u8,
        stride: usize,
        dst: [*mut u64; 4],
        count: usize,
    ) {
        let mut i = 0usize;
        let mut p = src_base;
        while i + 4 <= count {
            // SAFETY: rows `i..i+4` have 32 readable bytes each and `dst[0..4]` have 4 writable
            // `u64` slots at `i..i+4`; `Avx2` proves AVX2 support.
            unsafe {
                let r0 = _mm256_loadu_si256(p as *const __m256i);
                let r1 = _mm256_loadu_si256(p.add(stride) as *const __m256i);
                let r2 = _mm256_loadu_si256(p.add(stride * 2) as *const __m256i);
                let r3 = _mm256_loadu_si256(p.add(stride * 3) as *const __m256i);

                let t0 = _mm256_unpacklo_epi64(r0, r1);
                let t1 = _mm256_unpackhi_epi64(r0, r1);
                let t2 = _mm256_unpacklo_epi64(r2, r3);
                let t3 = _mm256_unpackhi_epi64(r2, r3);

                let c0 = _mm256_permute2x128_si256::<0x20>(t0, t2);
                let c1 = _mm256_permute2x128_si256::<0x20>(t1, t3);
                let c2 = _mm256_permute2x128_si256::<0x31>(t0, t2);
                let c3 = _mm256_permute2x128_si256::<0x31>(t1, t3);

                _mm256_storeu_si256(dst[0].add(i) as *mut __m256i, c0);
                _mm256_storeu_si256(dst[1].add(i) as *mut __m256i, c1);
                _mm256_storeu_si256(dst[2].add(i) as *mut __m256i, c2);
                _mm256_storeu_si256(dst[3].add(i) as *mut __m256i, c3);

                p = p.add(stride * 4);
            }
            i += 4;
        }
        while i < count {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = p as *const u64;
                dst[0].add(i).write(row.read_unaligned());
                dst[1].add(i).write(row.add(1).read_unaligned());
                dst[2].add(i).write(row.add(2).read_unaligned());
                dst[3].add(i).write(row.add(3).read_unaligned());
                p = p.add(stride);
            }
            i += 1;
        }
    }

    #[inline(always)]
    unsafe fn scatter_4x8_stride(
        self,
        src: [*const u64; 4],
        dst_base: *mut u8,
        stride: usize,
        count: usize,
    ) {
        let mut i = 0usize;
        let mut p = dst_base;
        while i + 4 <= count {
            // SAFETY: `src[0..4]` have 4 readable `u64`s at `i..i+4` and rows `i..i+4` have 32
            // writable bytes each; `Avx2` proves AVX2 support.
            unsafe {
                let c0 = _mm256_loadu_si256(src[0].add(i) as *const __m256i);
                let c1 = _mm256_loadu_si256(src[1].add(i) as *const __m256i);
                let c2 = _mm256_loadu_si256(src[2].add(i) as *const __m256i);
                let c3 = _mm256_loadu_si256(src[3].add(i) as *const __m256i);

                let t0 = _mm256_unpacklo_epi64(c0, c1);
                let t1 = _mm256_unpackhi_epi64(c0, c1);
                let t2 = _mm256_unpacklo_epi64(c2, c3);
                let t3 = _mm256_unpackhi_epi64(c2, c3);

                let r0 = _mm256_permute2x128_si256::<0x20>(t0, t2);
                let r1 = _mm256_permute2x128_si256::<0x20>(t1, t3);
                let r2 = _mm256_permute2x128_si256::<0x31>(t0, t2);
                let r3 = _mm256_permute2x128_si256::<0x31>(t1, t3);

                _mm256_storeu_si256(p as *mut __m256i, r0);
                _mm256_storeu_si256(p.add(stride) as *mut __m256i, r1);
                _mm256_storeu_si256(p.add(stride * 2) as *mut __m256i, r2);
                _mm256_storeu_si256(p.add(stride * 3) as *mut __m256i, r3);

                p = p.add(stride * 4);
            }
            i += 4;
        }
        while i < count {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = p as *mut u64;
                row.write_unaligned(src[0].add(i).read());
                row.add(1).write_unaligned(src[1].add(i).read());
                row.add(2).write_unaligned(src[2].add(i).read());
                row.add(3).write_unaligned(src[3].add(i).read());
                p = p.add(stride);
            }
            i += 1;
        }
    }

    #[inline(always)]
    unsafe fn gather_4x8_rows(self, rows: &[u64], offset: usize, dst: [*mut u64; 4]) {
        let count = rows.len();
        let mut i = 0usize;
        while i + 4 <= count {
            // SAFETY: `rows[i..i+4]` each have 32 readable bytes at `offset` and `dst[0..4]` have
            // 4 writable `u64` slots; `Avx2` proves AVX2 support.
            unsafe {
                let r0 = _mm256_loadu_si256(
                    (*rows.get_unchecked(i) as usize + offset) as *const __m256i,
                );
                let r1 = _mm256_loadu_si256(
                    (*rows.get_unchecked(i + 1) as usize + offset) as *const __m256i,
                );
                let r2 = _mm256_loadu_si256(
                    (*rows.get_unchecked(i + 2) as usize + offset) as *const __m256i,
                );
                let r3 = _mm256_loadu_si256(
                    (*rows.get_unchecked(i + 3) as usize + offset) as *const __m256i,
                );

                let t0 = _mm256_unpacklo_epi64(r0, r1);
                let t1 = _mm256_unpackhi_epi64(r0, r1);
                let t2 = _mm256_unpacklo_epi64(r2, r3);
                let t3 = _mm256_unpackhi_epi64(r2, r3);

                _mm256_storeu_si256(
                    dst[0].add(i) as *mut __m256i,
                    _mm256_permute2x128_si256::<0x20>(t0, t2),
                );
                _mm256_storeu_si256(
                    dst[1].add(i) as *mut __m256i,
                    _mm256_permute2x128_si256::<0x20>(t1, t3),
                );
                _mm256_storeu_si256(
                    dst[2].add(i) as *mut __m256i,
                    _mm256_permute2x128_si256::<0x31>(t0, t2),
                );
                _mm256_storeu_si256(
                    dst[3].add(i) as *mut __m256i,
                    _mm256_permute2x128_si256::<0x31>(t1, t3),
                );
            }
            i += 4;
        }
        while i < count {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = (*rows.get_unchecked(i) as usize + offset) as *const u64;
                dst[0].add(i).write(row.read_unaligned());
                dst[1].add(i).write(row.add(1).read_unaligned());
                dst[2].add(i).write(row.add(2).read_unaligned());
                dst[3].add(i).write(row.add(3).read_unaligned());
            }
            i += 1;
        }
    }

    #[inline(always)]
    unsafe fn scatter_4x8_rows(self, src: [*const u64; 4], rows: &[u64], offset: usize) {
        let count = rows.len();
        let mut i = 0usize;
        while i + 4 <= count {
            // SAFETY: `src[0..4]` have 4 readable `u64`s at `i..i+4` and `rows[i..i+4]` each have
            // 32 writable bytes at `offset`; `Avx2` proves AVX2 support.
            unsafe {
                let c0 = _mm256_loadu_si256(src[0].add(i) as *const __m256i);
                let c1 = _mm256_loadu_si256(src[1].add(i) as *const __m256i);
                let c2 = _mm256_loadu_si256(src[2].add(i) as *const __m256i);
                let c3 = _mm256_loadu_si256(src[3].add(i) as *const __m256i);

                let t0 = _mm256_unpacklo_epi64(c0, c1);
                let t1 = _mm256_unpackhi_epi64(c0, c1);
                let t2 = _mm256_unpacklo_epi64(c2, c3);
                let t3 = _mm256_unpackhi_epi64(c2, c3);

                _mm256_storeu_si256(
                    (*rows.get_unchecked(i) as usize + offset) as *mut __m256i,
                    _mm256_permute2x128_si256::<0x20>(t0, t2),
                );
                _mm256_storeu_si256(
                    (*rows.get_unchecked(i + 1) as usize + offset) as *mut __m256i,
                    _mm256_permute2x128_si256::<0x20>(t1, t3),
                );
                _mm256_storeu_si256(
                    (*rows.get_unchecked(i + 2) as usize + offset) as *mut __m256i,
                    _mm256_permute2x128_si256::<0x31>(t0, t2),
                );
                _mm256_storeu_si256(
                    (*rows.get_unchecked(i + 3) as usize + offset) as *mut __m256i,
                    _mm256_permute2x128_si256::<0x31>(t1, t3),
                );
            }
            i += 4;
        }
        while i < count {
            // SAFETY: forwarded to the caller.
            unsafe {
                let row = (*rows.get_unchecked(i) as usize + offset) as *mut u64;
                row.write_unaligned(src[0].add(i).read());
                row.add(1).write_unaligned(src[1].add(i).read());
                row.add(2).write_unaligned(src[2].add(i).read());
                row.add(3).write_unaligned(src[3].add(i).read());
            }
            i += 1;
        }
    }

    #[inline(always)]
    unsafe fn write_rows(self, rows: u64, first: u32, out: *mut u32) -> usize {
        let mut written = 0;
        // SAFETY: the table row holds 8 bytes, and `out` has room for 8 rows from each count
        // on, which grows by 8 at most.
        unsafe {
            let mut first = _mm256_set1_epi32(first as i32);
            for byte in rows.to_le_bytes() {
                let rows = _mm256_add_epi32(positions(byte), first);
                _mm256_storeu_si256(out.add(written) as *mut __m256i, rows);
                written += byte.count_ones() as usize;
                first = _mm256_add_epi32(first, _mm256_set1_epi32(8));
            }
        }
        written
    }

    #[inline(always)]
    unsafe fn write_kept(self, rows: &[u32; 8], kept: u8, out: *mut u32) -> usize {
        // SAFETY: `out` has room for 8 rows.
        unsafe {
            let rows = _mm256_loadu_si256(rows.as_ptr() as *const __m256i);
            let rows = _mm256_permutevar8x32_epi32(rows, positions(kept));
            _mm256_storeu_si256(out as *mut __m256i, rows);
        }
        kept.count_ones() as usize
    }

    #[inline(always)]
    fn max_u32(self, values: &[u32]) -> u32 {
        // SAFETY: `Avx2` proves AVX2; all loads stay within `values`.
        unsafe {
            let mut ptr = values.as_ptr();
            let mut rem = values.len();
            let mut m0 = _mm256_setzero_si256();
            let mut m1 = _mm256_setzero_si256();
            while rem >= 16 {
                m0 = _mm256_max_epu32(m0, _mm256_loadu_si256(ptr as *const __m256i));
                m1 = _mm256_max_epu32(m1, _mm256_loadu_si256(ptr.add(8) as *const __m256i));
                ptr = ptr.add(16);
                rem -= 16;
            }
            let mut m = _mm256_max_epu32(m0, m1);
            if rem >= 8 {
                m = _mm256_max_epu32(m, _mm256_loadu_si256(ptr as *const __m256i));
                ptr = ptr.add(8);
                rem -= 8;
            }
            let hi = _mm256_extracti128_si256::<1>(m);
            let lo = _mm256_castsi256_si128(m);
            let v4 = _mm_max_epu32(lo, hi);
            let v2 = _mm_max_epu32(v4, _mm_shuffle_epi32::<0x4E>(v4));
            let v1 = _mm_max_epu32(v2, _mm_shuffle_epi32::<0xB1>(v2));
            let mut max = _mm_cvtsi128_si32(v1) as u32;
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
        // SAFETY: 8 chunks of 8 bytes; before chunk `i`, `written <= i * 8 <= 56`.
        unsafe {
            for (i, byte) in mask.to_le_bytes().into_iter().enumerate() {
                let v = _mm_loadl_epi64(src.add(i * 8) as *const __m128i);
                let idx = _mm_loadl_epi64(COMPRESS8[byte as usize].as_ptr() as *const __m128i);
                let packed = _mm_shuffle_epi8(v, idx);
                _mm_storel_epi64(dst.add(written) as *mut __m128i, packed);
                written += byte.count_ones() as usize;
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
        // SAFETY: 8 chunks of 8 `u16`s (16 bytes); before chunk `i`, `written <= i * 8 <= 56`.
        unsafe {
            let ones = _mm_set1_epi8(1);
            for (i, byte) in mask.to_le_bytes().into_iter().enumerate() {
                let v = _mm_loadu_si128(src.add(i * 8) as *const __m128i);
                let p = _mm_loadl_epi64(COMPRESS8[byte as usize].as_ptr() as *const __m128i);
                let p2 = _mm_add_epi8(p, p);
                let idx = _mm_unpacklo_epi8(p2, _mm_add_epi8(p2, ones));
                let packed = _mm_shuffle_epi8(v, idx);
                _mm_storeu_si128(dst.add(written) as *mut __m128i, packed);
                written += byte.count_ones() as usize;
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
        // SAFETY: 8 chunks of 8 `u32`s (32 bytes); before chunk `i`, `written <= i * 8 <= 56`.
        unsafe {
            for (i, byte) in mask.to_le_bytes().into_iter().enumerate() {
                let v = _mm256_loadu_si256(src.add(i * 8) as *const __m256i);
                let packed = _mm256_permutevar8x32_epi32(v, positions(byte));
                _mm256_storeu_si256(dst.add(written) as *mut __m256i, packed);
                written += byte.count_ones() as usize;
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
        // SAFETY: 16 chunks of 4 `u64`s (32 bytes); before chunk `i`, `written <= i * 4 <= 60`.
        unsafe {
            let mut m = mask;
            for i in 0..16 {
                let nibble = (m & 15) as usize;
                m >>= 4;
                let v = _mm256_loadu_si256(src.add(i * 4) as *const __m256i);
                let idx = _mm256_loadu_si256(COMPRESS4_U64[nibble].as_ptr() as *const __m256i);
                let packed = _mm256_permutevar8x32_epi32(v, idx);
                _mm256_storeu_si256(dst.add(written) as *mut __m256i, packed);
                written += nibble.count_ones() as usize;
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
        // SAFETY: `Avx2` proves AVX2; loads stay within `values`.
        unsafe {
            let sent_v = _mm256_set1_epi64x(sentinel);
            let mut i = 0usize;
            if !*has_seen_sentinel {
                if !is_non_decreasing_i64_scalar(&values[..1], sentinel, prev, has_seen_sentinel) {
                    return false;
                }
                i = 1;
                if !*has_seen_sentinel {
                    while i + 4 <= values.len() {
                        let cur = _mm256_loadu_si256(values.as_ptr().add(i) as *const __m256i);
                        let sent = _mm256_cmpeq_epi64(cur, sent_v);
                        if _mm256_movemask_pd(_mm256_castsi256_pd(sent)) != 0 {
                            *prev = Some(values[i - 1]);
                            if !is_non_decreasing_i64_scalar(
                                &values[i..i + 4],
                                sentinel,
                                prev,
                                has_seen_sentinel,
                            ) {
                                return false;
                            }
                            i += 4;
                            if *has_seen_sentinel {
                                break;
                            }
                            continue;
                        }
                        let prev_v =
                            _mm256_loadu_si256(values.as_ptr().add(i - 1) as *const __m256i);
                        let fell = _mm256_cmpgt_epi64(prev_v, cur);
                        if _mm256_movemask_pd(_mm256_castsi256_pd(fell)) != 0 {
                            return false;
                        }
                        i += 4;
                    }
                    if !*has_seen_sentinel {
                        *prev = Some(values[i - 1]);
                        return is_non_decreasing_i64_scalar(
                            &values[i..],
                            sentinel,
                            prev,
                            has_seen_sentinel,
                        );
                    }
                }
            }
            while i + 4 <= values.len() {
                let v = _mm256_loadu_si256(values.as_ptr().add(i) as *const __m256i);
                let eq = _mm256_cmpeq_epi64(v, sent_v);
                if _mm256_movemask_pd(_mm256_castsi256_pd(eq)) != 0xF {
                    return false;
                }
                i += 4;
            }
            is_non_decreasing_i64_scalar(&values[i..], sentinel, prev, has_seen_sentinel)
        }
    }

    #[inline(always)]
    unsafe fn stream_line_64(self, dst: *mut u8, src: *const u8) {
        debug_assert!((dst as usize).is_multiple_of(64));
        // SAFETY: `Avx2` proves AVX2; `dst` is 64-byte aligned (both 32-byte halves are 32-byte
        // aligned) with 64 writable bytes and `src` holds 64 readable bytes disjoint from `dst`.
        unsafe {
            let v0 = _mm256_loadu_si256(src as *const __m256i);
            let v1 = _mm256_loadu_si256(src.add(32) as *const __m256i);
            _mm256_stream_si256(dst as *mut __m256i, v0);
            _mm256_stream_si256(dst.add(32) as *mut __m256i, v1);
        }
    }

    #[inline(always)]
    fn stream_fence(self) {
        // SAFETY: `_mm_sfence` is baseline SSE on x86-64.
        unsafe { _mm_sfence() };
    }
}

/// Probes 8 bit offsets in `d32` against the 256-bit table in `tbl` (8 x `u32`).
///
/// Shifting `w` left by `(!d32) & 31 == 31 - (d32 & 31)` places the tested bit directly in the
/// sign bit so `vmovmskps` extracts all 8 hits in one instruction.
///
/// # Safety
/// The CPU supports AVX2.
#[inline(always)]
unsafe fn avx2_reg_bitset_8(tbl: __m256i, v31: __m256i, d32: __m256i) -> u32 {
    // SAFETY: register-only AVX2 arithmetic.
    unsafe {
        let word_idx = _mm256_srli_epi32::<5>(d32);
        let word = _mm256_permutevar8x32_epi32(tbl, word_idx);
        let shift = _mm256_andnot_si256(d32, v31);
        let shifted = _mm256_sllv_epi32(word, shift);
        _mm256_movemask_ps(_mm256_castsi256_ps(shifted)) as u32
    }
}

/// The lanes of 32 bits of 4 vectors as 16 bits each, in the order of the instruction.
///
/// # Safety
/// The CPU supports AVX2.
#[inline(always)]
unsafe fn pack([a, b, c, d]: [__m256i; 4]) -> [__m256i; 2] {
    // SAFETY: as the caller ensures.
    unsafe { [_mm256_packs_epi32(a, b), _mm256_packs_epi32(c, d)] }
}

/// The lanes whose bits `mask` has, in order, then zeros.
///
/// # Safety
/// The CPU has AVX2.
#[inline(always)]
unsafe fn positions(mask: u8) -> __m256i {
    // SAFETY: the table row holds 8 bytes.
    unsafe {
        let lanes = COMPRESS8[mask as usize].as_ptr() as *const __m128i;
        _mm256_cvtepu8_epi32(_mm_loadl_epi64(lanes))
    }
}

/// The place that each lane takes, see [`build_expand`].
static EXPAND8: [[u8; 8]; 256] = build_expand();

/// Permutation indices for compressing 4 `u64` lanes into 32-bit half indices via
/// `_mm256_permutevar8x32_epi32`.
static COMPRESS4_U64: [[i32; 8]; 16] = {
    let mut table = [[0i32; 8]; 16];
    let mut mask = 0;
    while mask < 16 {
        let mut out_lane = 0;
        let mut bit: i32 = 0;
        while bit < 4 {
            if (mask >> bit) & 1 != 0 {
                table[mask][out_lane * 2] = bit * 2;
                table[mask][out_lane * 2 + 1] = bit * 2 + 1;
                out_lane += 1;
            }
            bit += 1;
        }
        mask += 1;
    }
    table
};

/// [`EXPAND8`] for 4 lanes of 64 bits, as the places of their halves of 32 bits.
static EXPAND4_U64: [[i32; 8]; 16] = {
    let lanes = build_expand::<4, 16>();
    let mut table = [[i32::MIN; 8]; 16];
    let mut at = 0;
    while at < 16 * 8 {
        let (mask, half) = (at / 8, at % 8);
        let place = lanes[mask][half / 2];
        if place < 128 {
            table[mask][half] = place as i32 * 2 + half as i32 % 2;
        }
        at += 1;
    }
    table
};
