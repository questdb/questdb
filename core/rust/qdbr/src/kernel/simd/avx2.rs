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
    copy_tail, dst8, KeyRange, RowMask, Simd, SimdTask, Words, CHUNK, COMPRESS8, TUPLE_PADDING,
};
use crate::kernel::hash::{WORD_M0, WORD_M1, WORD_M2, WORD_M3, WORD_S0, WORD_S1};
use std::arch::x86_64::*;
use std::simd::u8x16;

#[derive(Clone, Copy)]
pub struct Avx2(());

/// Runs `task` with AVX2 code.
///
/// # Safety
///
/// The CPU supports AVX2, FMA and POPCNT.
#[target_feature(enable = "avx2,fma,popcnt")]
pub unsafe fn run<T: SimdTask>(task: T) -> T::Output {
    task.run(Avx2(()))
}

impl Simd for Avx2 {
    const U64_WINDOW: usize = 32;
    const U32_WINDOW: usize = 32;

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
    fn first_u64(self, window: &[u8; TUPLE_PADDING], key: u64) -> usize {
        // SAFETY: `window` holds 32 bytes.
        let hits = unsafe {
            let v = _mm256_loadu_si256(window.as_ptr() as *const __m256i);
            let equal = _mm256_cmpeq_epi64(v, _mm256_set1_epi64x(key as i64));
            _mm256_movemask_pd(_mm256_castsi256_pd(equal))
        };
        (hits | 1 << 4).trailing_zeros() as usize
    }

    #[inline(always)]
    fn first_u32(self, window: &[u8; TUPLE_PADDING], key: u32) -> usize {
        // SAFETY: `window` holds 32 bytes.
        let hits = unsafe {
            let v = _mm256_loadu_si256(window.as_ptr() as *const __m256i);
            let equal = _mm256_cmpeq_epi32(v, _mm256_set1_epi32(key as i32));
            _mm256_movemask_ps(_mm256_castsi256_ps(equal))
        };
        (hits | 1 << 8).trailing_zeros() as usize
    }

    #[inline(always)]
    fn shuffle(self, table: u8x16, indexes: u8x16) -> u8x16 {
        // SAFETY: register-only arithmetic.
        unsafe { _mm_shuffle_epi8(table.into(), indexes.into()) }.into()
    }

    #[inline(always)]
    fn compress(self, mask: &RowMask, base: usize, out: &mut [i32], mut written: usize) -> usize {
        for (w, &bits) in mask.iter().enumerate() {
            if bits == 0 {
                continue;
            }
            for (b, byte) in bits.to_le_bytes().into_iter().enumerate() {
                let first = (base + w * 64 + b * 8) as i32;
                let count = byte.count_ones() as usize;
                // SAFETY: the table row holds 8 bytes; `dst` and `buffer`
                // hold 8 indexes.
                unsafe {
                    let offsets = _mm256_cvtepu8_epi32(_mm_loadl_epi64(
                        COMPRESS8[byte as usize].as_ptr() as *const __m128i,
                    ));
                    let rows = _mm256_add_epi32(offsets, _mm256_set1_epi32(first));
                    match dst8(out, written) {
                        Some(dst) => _mm256_storeu_si256(dst.as_mut_ptr() as *mut __m256i, rows),
                        None => {
                            let mut buffer = [0i32; 8];
                            _mm256_storeu_si256(buffer.as_mut_ptr() as *mut __m256i, rows);
                            copy_tail(out, written, &buffer, count);
                        }
                    }
                }
                written += count;
            }
        }
        written
    }
}
